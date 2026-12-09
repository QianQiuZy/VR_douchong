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

from . import DanmakuBucketTarget
from .danmaku_recovery import connect_journal, journal_path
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


def _open():
    path = journal_path()
    path.touch(mode=0o600, exist_ok=True)
    return connect_journal(path)


def _store(entries):
    with closing(_open()) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS payment_work ("
                   "seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, event TEXT NOT NULL)")
        db.executemany("INSERT INTO payment_work(id,event) VALUES (?,?) ON CONFLICT(id) DO NOTHING",
                       [(ident, _encode(event)) for ident, event in entries])


def _delete(ident):
    with closing(_open()) as db, db:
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
        self.unjournaled = {}
        self.direct_pending = 0
        self.pending = Counter()
        self._closing = False
        self._journal_fallback = asyncio.Event()

    async def _io(self, executor, fn, *args):
        return await asyncio.get_running_loop().run_in_executor(executor, partial(fn, *args))

    async def start(self):
        for ident, event in await self._io(self.journal, _load):
            index = event.room_id % len(self.queues)
            self.pending[event.room_id] += 1
            self.queues[index].put_nowait((ident, event, False))
        self.workers = [asyncio.create_task(self._run(index)) for index in range(len(self.queues))]

    async def submit(self, events):
        await asyncio.shield(self.submit_later(events))

    async def _submit(self, events):
        if not events:
            return
        room = events[0].room_id
        index = room % len(self.queues)
        async with self.admission[index]:
            for group in batched(events, min(32, self._capacity)):
                entries = []
                reserved = 0
                try:
                    for event in group:
                        if not self._closing:
                            await self.slots[index].acquire()
                            reserved += 1
                        self.pending[event.room_id] += 1
                        entries.append((uuid4().hex, event))
                    delay = 0.1
                    while True:
                        try:
                            await self._io(self.journal, _store, entries)
                            break
                        except (OSError, sqlite3.Error) as exc:
                            if self._journal_fallback.is_set():
                                logger.error("[Payment] SQLite 不可写，停机时尝试直接入账 room_id=%s events=%s",
                                             room, len(entries))
                                self.direct_pending += len(entries)
                                entries = [(None, event) for _, event in entries]
                                break
                            logger.warning("[Payment] 暂存待重试 room_id=%s error_type=%s",
                                           room, type(exc).__name__)
                            try:
                                await asyncio.wait_for(self._journal_fallback.wait(), timeout=delay)
                            except TimeoutError:
                                pass
                            delay = min(5, delay * 2)
                    self.unjournaled[asyncio.current_task()] -= len(entries)
                    for position, (ident, event) in enumerate(entries):
                        self.queues[index].put_nowait((ident, event, position < reserved))
                except BaseException:
                    for position, (_, event) in enumerate(entries):
                        self._finished(index, event.room_id, position < reserved)
                    raise

    def submit_later(self, events):
        # Only one room submits a frame. Grouping also reduces SQLite commits.
        task = self.track(self._submit(events))
        self.unjournaled[task] = len(events)
        return task

    def track(self, coroutine):
        task = asyncio.create_task(coroutine)
        self.submissions.add(task)
        task.add_done_callback(self._submission_done)
        return task

    def _submission_done(self, task):
        self.submissions.discard(task)
        self.unjournaled.pop(task, None)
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
            try:
                delay = 0.1
                stage = "persist"
                while True:
                    try:
                        if stage == "persist":
                            await self._io(self.executor, persist_payment, event)
                            stage = "delete"
                        if ident is not None:
                            await self._io(self.journal, _delete, ident)
                        break
                    except (DataError, IntegrityError):
                        raise
                    except _RETRYABLE as exc:
                        if stage == "delete" and self._journal_fallback.is_set():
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
                             event.room_id, ident or event.token, stage, error_type)
                try:
                    if ident is None:
                        await self._io(self.journal, _store, [(event.token, event)])
                    await self._io(self.journal, _quarantine, ident or event.token, stage, error_type)
                except Exception as quarantine_error:
                    logger.error("[Payment] 隔离失败 room_id=%s work_id=%s 已暂存=%s error_type=%s",
                                 event.room_id, ident or event.token, ident is not None,
                                 type(quarantine_error).__name__)
            finally:
                if ident is None:
                    self.direct_pending -= 1
                queue.task_done()
                self._finished(index, event.room_id, release)

    async def close(self, timeout=10, *, journal_timeout=6):
        self._closing = True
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
                    break
            self._journal_fallback.set()
            async with asyncio.timeout(timeout):
                while self.submissions:
                    await asyncio.wait(tuple(self.submissions))
                await asyncio.gather(*(queue.join() for queue in self.queues))
        except TimeoutError:
            logger.warning("[Payment] 停机排空超时，已暂存的交易下次启动继续处理，未确认持久化 events=%s",
                           sum(self.unjournaled.values()) + self.direct_pending)
        finally:
            tasks = [*self.submissions, *self.workers]
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.executor.shutdown(wait=False, cancel_futures=True)
            self.journal.shutdown(wait=False, cancel_futures=True)


writer: PaymentWriter | None = None
