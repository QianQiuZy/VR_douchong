"""Ordered, bounded collection work and durable payment retries."""

import asyncio
import datetime
import json
import logging
import sqlite3
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import asdict
from functools import partial
from itertools import batched
from uuid import uuid4

from redis import RedisError
from sqlalchemy.exc import DataError, IntegrityError, SQLAlchemyError

from . import DanmakuBucketTarget, collection_journal, config
from .collection_journal import PAYMENT_INSERT, connect_journal, journal_path, prepare_payments
from .repositories.payments import Payment, persist_payment

logger = logging.getLogger(__name__)
_RETRYABLE = (RedisError, SQLAlchemyError, sqlite3.Error, OSError)


def _encode(event):
    return json.dumps(asdict(event), default=datetime.datetime.isoformat)


def _decode(body):
    values = json.loads(body)
    values["event_time"] = datetime.datetime.fromisoformat(values["event_time"])
    identities = values["identities"]
    if values["category"] == "gift" and len(identities) == 2 and all(
        identity.startswith("gift:") for identity in identities
    ):
        # Older journals stored the transaction ID first and the reusable rnd second.
        values["identities"] = identities[:1]
    if target := values["target"]:
        for name in ("start_time", "end_time"):
            target[name] = datetime.datetime.fromisoformat(target[name])
        values["target"] = DanmakuBucketTarget(**target)
    values["whale_shares"] = tuple((uid, coins) for uid, coins in values.get("whale_shares", ()))
    return Payment(**values)


def _open(*, timeout=5):
    path = journal_path()
    path.touch(mode=0o600, exist_ok=True)
    return connect_journal(path, timeout=timeout)


def _store(entries):
    with closing(_open(timeout=0.1)) as db, db:
        prepare_payments(db)
        db.executemany(PAYMENT_INSERT, [(ident, _encode(event)) for ident, event in entries])


def _delete(ident):
    with closing(_open(timeout=0.1)) as db, db:
        db.execute("DELETE FROM payment_work WHERE id=?", (ident,))


def _quarantine(ident, stage, error_type):
    with closing(_open()) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS payment_quarantine ("
                   "id TEXT PRIMARY KEY, event TEXT NOT NULL, stage TEXT NOT NULL, error_type TEXT NOT NULL)")
        db.execute(
            "INSERT INTO payment_quarantine(id,event,stage,error_type) "
            "SELECT id,event,?,? FROM payment_work WHERE id=?",
            (stage, error_type, ident),
        )
        db.execute("DELETE FROM payment_work WHERE id=?", (ident,))


def _load():
    with closing(_open()) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='payment_work'").fetchone():
            return []
        return [(ident, _decode(body)) for ident, body in db.execute(
            "SELECT id,event FROM payment_work ORDER BY seq"
        )]


class PaymentWriter:
    """Backpressure per shard, SQLite before delivery, serial writes per room."""

    def __init__(self, workers=4, capacity=256):
        self._capacity = capacity
        self.queues = [asyncio.Queue() for _ in range(workers)]
        self.admission = [asyncio.Lock() for _ in self.queues]
        self.slots = [asyncio.Semaphore(capacity) for _ in self.queues]
        self.executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="payment-db")
        self.journal = ThreadPoolExecutor(max_workers=1, thread_name_prefix="payment-journal")
        self.workers = []
        self.submissions = set()
        self._unconfirmed = {}
        self.pending = Counter()
        self.closing = asyncio.Event()
        self._journal_fallback = asyncio.Event()

    async def _io(self, executor, fn, *args):
        return await asyncio.get_running_loop().run_in_executor(executor, partial(fn, *args))

    async def start(self):
        await self._io(self.journal, collection_journal.restore_handoff)
        for ident, event in await self._io(self.journal, _load):
            index = event.room_id % len(self.queues)
            self.pending[event.room_id] += 1
            self.queues[index].put_nowait((ident, event, False))
        self.workers = [asyncio.create_task(self._run(index)) for index in range(len(self.queues))]

    async def submit(self, events):
        await asyncio.shield(self.submit_later(events))

    async def _submit(self, work):
        if not work:
            return
        room = work[0][1].room_id
        index = room % len(self.queues)
        async with self.admission[index]:
            for group in batched(work, min(32, self._capacity)):
                entries = []
                reserved = 0
                try:
                    for ident, event in group:
                        if not self.closing.is_set():
                            await self.slots[index].acquire()
                            reserved += 1
                        self.pending[event.room_id] += 1
                        entries.append((ident, event))
                    delay = 0.1
                    while not self._journal_fallback.is_set():
                        try:
                            await self._io(self.journal, _store, entries)
                            for ident, _ in entries:
                                self._unconfirmed.pop(ident)
                            break
                        except (OSError, sqlite3.Error) as exc:
                            logger.warning("[Payment] 暂存待重试 room_id=%s error_type=%s",
                                           room, type(exc).__name__)
                            try:
                                await asyncio.wait_for(self._journal_fallback.wait(), timeout=delay)
                            except TimeoutError:
                                pass
                            delay = min(5, delay * 2)
                    else:
                        logger.warning("[Payment] 停机时直接入账 room_id=%s events=%s", room, len(entries))
                    for position, (ident, event) in enumerate(entries):
                        self.queues[index].put_nowait((ident, event, position < reserved))
                except BaseException:
                    for position, (_, event) in enumerate(entries):
                        self._finished(index, event.room_id, position < reserved)
                    raise

    def submit_later(self, events):
        # Only one room submits a frame. Grouping also reduces SQLite commits.
        work = [(uuid4().hex, event) for event in events]
        self._unconfirmed.update(work)
        return self.track(self._submit(work))

    def track(self, coroutine):
        task = asyncio.create_task(coroutine)
        self.submissions.add(task)
        task.add_done_callback(self._submission_done)
        return task

    def _submission_done(self, task):
        self.submissions.discard(task)
        if not task.cancelled() and task.exception() is not None:
            logger.error("[Payment] 暂存失败 error_type=%s", type(task.exception()).__name__)

    def _finished(self, index, room, release):
        self.pending[room] -= 1
        if not self.pending[room]:
            del self.pending[room]
        if release:
            self.slots[index].release()

    async def _run(self, index):
        queue = self.queues[index]
        while True:
            ident, event, release = await queue.get()
            direct = ident in self._unconfirmed
            try:
                delay = 0.1
                stage = "persist"
                while True:
                    try:
                        if stage == "persist":
                            await self._io(self.executor, persist_payment, event)
                            if direct:
                                self._unconfirmed.pop(ident)
                                break
                            stage = "delete"
                        if not self._journal_fallback.is_set():
                            await self._io(self.journal, _delete, ident)
                        break
                    except (DataError, IntegrityError):
                        raise
                    except _RETRYABLE as exc:
                        if stage == "delete" and self.closing.is_set():
                            logger.warning("[Payment] 交易已入账，暂存记录将在重启后清除 work_id=%s", ident)
                            break
                        logger.warning("[Payment] 入账待重试 room_id=%s error_type=%s",
                                       event.room_id, type(exc).__name__)
                        if stage == "delete":
                            try:
                                await asyncio.wait_for(self._journal_fallback.wait(), timeout=delay)
                            except TimeoutError:
                                pass
                        else:
                            await asyncio.sleep(delay)
                        delay = min(5, delay * 2)
            except Exception as exc:
                error_type = type(exc).__name__
                logger.error("[Payment] 交易待人工核对 room_id=%s work_id=%s stage=%s error_type=%s",
                             event.room_id, ident, stage, error_type)
                try:
                    if direct:
                        await self._io(self.journal, _store, [(ident, event)])
                        self._unconfirmed.pop(ident)
                    await self._io(self.journal, _quarantine, ident, stage, error_type)
                except Exception as quarantine_error:
                    logger.error("[Payment] 隔离失败 room_id=%s work_id=%s 已暂存=%s error_type=%s",
                                 event.room_id, ident, ident not in self._unconfirmed,
                                 type(quarantine_error).__name__)
            finally:
                queue.task_done()
                self._finished(index, event.room_id, release)

    async def close(self, timeout=config.PAYMENT_DRAIN_TIMEOUT_SECONDS, *,
                    journal_timeout=config.JOURNAL_SHUTDOWN_TIMEOUT_SECONDS):
        self.closing.set()
        # A stalled database can fill a shard. Wake the one submitter holding its
        # admission lock so all accepted work can reach SQLite in submission order.
        for slots in self.slots:
            slots.release()
        try:
            deadline = asyncio.get_running_loop().time() + journal_timeout
            while self.submissions:
                _, pending = await asyncio.wait(tuple(self.submissions), timeout=max(
                    0, deadline - asyncio.get_running_loop().time()))
                if pending:
                    self._journal_fallback.set()
                    break
            async with asyncio.timeout(timeout):
                while self.submissions:
                    await asyncio.wait(tuple(self.submissions))
                await asyncio.gather(*(queue.join() for queue in self.queues))
        except TimeoutError:
            logger.warning("[Payment] 停机排空超时，已暂存的交易下次启动继续处理，未确认持久化 events=%s",
                           len(self._unconfirmed))
        finally:
            tasks = [*self.submissions, *self.workers]
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.executor.shutdown(wait=False, cancel_futures=True)
            self.journal.shutdown(wait=False, cancel_futures=True)
            if self._unconfirmed:
                # A running SQL commit may still succeed. Both paths retain the same receipt and work IDs.
                rows = [(None, ident, _encode(event)) for ident, event in self._unconfirmed.items()]
                try:
                    await asyncio.to_thread(collection_journal.save_handoff, "payment", rows)
                except (OSError, sqlite3.Error) as exc:
                    logger.error("[Payment] 独立停机日志不可写，未确认持久化 events=%s error_type=%s",
                                 len(rows), type(exc).__name__)
                else:
                    logger.warning("[Payment] %s 笔未确认交易已保存在独立停机日志", len(rows))
                    self._unconfirmed.clear()


writer: PaymentWriter | None = None
