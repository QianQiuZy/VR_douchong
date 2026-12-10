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
from .collection_journal import PAYMENT_INSERT, PRIMARY_BUSY_TIMEOUT, journal_path, prepare_payments, write_journal
from .repositories.payments import Payment, commit_payment, project_payment_metrics

logger = logging.getLogger(__name__)
_JOURNAL_ERRORS = (sqlite3.Error, OSError)
_METRICS_RETRYABLE = (RedisError, SQLAlchemyError, *_JOURNAL_ERRORS)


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
    return sqlite3.connect(journal_path(), timeout=PRIMARY_BUSY_TIMEOUT)


def _store(entries):
    rows = [(ident, _encode(event)) for ident, event in entries]
    with write_journal() as db:
        prepare_payments(db)
        db.executemany(PAYMENT_INSERT, rows)


def _delete(ident):
    with write_journal() as db:
        db.execute("DELETE FROM payment_work WHERE id=?", (ident,))


def _quarantine(ident, stage, error_type):
    with write_journal() as db:
        db.execute("CREATE TABLE IF NOT EXISTS payment_quarantine ("
                   "id TEXT PRIMARY KEY, event TEXT NOT NULL, stage TEXT NOT NULL, error_type TEXT NOT NULL)")
        db.execute(
            "INSERT INTO payment_quarantine(id,event,stage,error_type) "
            "SELECT id,event,?,? FROM payment_work WHERE id=?",
            (stage, error_type, ident),
        )
        db.execute("DELETE FROM payment_work WHERE id=?", (ident,))


def _load(*, amounts_only=False):
    if not journal_path().exists():
        return []
    with closing(_open()) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='payment_work'").fetchone():
            return []
        condition = "WHERE metrics_shard IS NULL" if amounts_only else ""
        return [(ident, _decode(body)) for ident, body in db.execute(
            f"SELECT id,event FROM payment_work {condition} ORDER BY seq"
        )]


def _recover(shards):
    collection_journal.restore_handoff()
    pending = Counter()
    with write_journal() as db:
        prepare_payments(db)
        for room, first, last, count in db.execute(
            "SELECT metrics_room,MIN(metrics_shard),MAX(metrics_shard),COUNT(*) FROM payment_work "
            "WHERE metrics_shard IS NOT NULL GROUP BY metrics_room"
        ).fetchall():
            room_id = int(room)
            pending[room_id] = count
            shard = room_id % shards
            if first != shard or last != shard:
                db.execute("UPDATE payment_work SET metrics_shard=? WHERE metrics_room=?", (shard, room))
    return pending, _load(amounts_only=True)


def _mark_metrics(ident, room_id, index):
    with write_journal() as db:
        db.execute("UPDATE payment_work SET metrics_shard=?,metrics_room=? WHERE id=?",
                   (index, str(room_id), ident))


def _next_metrics(index):
    with closing(_open()) as db:
        row = db.execute("SELECT id,event FROM payment_work WHERE metrics_shard=? ORDER BY seq LIMIT 1",
                         (index,)).fetchone()
    return (row[0], _decode(row[1])) if row else None


class PaymentWriter:
    """Ordered amount writes and a disk-backed metrics queue for each shard."""

    def __init__(self, workers=4, capacity=256):
        self._capacity = capacity
        self.queues = [asyncio.Queue() for _ in range(workers)]
        self.admission = [asyncio.Lock() for _ in self.queues]
        self.slots = [asyncio.Semaphore(capacity) for _ in self.queues]
        self.executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="payment-db")
        self.journal = ThreadPoolExecutor(max_workers=1, thread_name_prefix="payment-journal")
        self.metrics_executor = ThreadPoolExecutor(max_workers=workers, thread_name_prefix="payment-metrics")
        # The SQLite index is the queue. At most one wake-up and one event per shard are in memory.
        self.metrics_queues = [asyncio.Queue(maxsize=1) for _ in self.queues]
        self.workers = []
        self.metrics_workers = []
        self.submissions = set()
        self._unconfirmed = {}
        self.pending = Counter()
        self.closing = asyncio.Event()
        self._journal_fallback = asyncio.Event()

    async def _io(self, executor, fn, *args):
        return await asyncio.get_running_loop().run_in_executor(executor, partial(fn, *args))

    async def start(self):
        pending_metrics, amounts = await self._io(self.journal, _recover, len(self.queues))
        self.pending.update(pending_metrics)
        for ident, event in amounts:
            index = event.room_id % len(self.queues)
            self.pending[event.room_id] += 1
            self.queues[index].put_nowait((ident, event, False))
        self.workers = [asyncio.create_task(self._run(index)) for index in range(len(self.queues))]
        self.metrics_workers = [asyncio.create_task(self._run_metrics(index)) for index in range(len(self.queues))]
        for room in pending_metrics:
            self._wake_metrics(room % len(self.queues))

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
                        entries.append((ident, event))
                    delay = 0.1
                    while not self._journal_fallback.is_set():
                        try:
                            await self._io(self.journal, _store, entries)
                            for ident, _ in entries:
                                self._unconfirmed.pop(ident)
                            break
                        except _JOURNAL_ERRORS as exc:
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
                    for _ in range(reserved):
                        self.slots[index].release()
                    raise

    def submit_later(self, events):
        # Only one room submits a frame. Grouping also reduces SQLite commits.
        work = [(uuid4().hex, event) for event in events]
        self._unconfirmed.update(work)
        self.pending.update(event.room_id for _, event in work)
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

    def _finished(self, room):
        self.pending[room] -= 1
        if not self.pending[room]:
            del self.pending[room]

    async def _commit_amount(self, event):
        delay = 0.1
        while True:
            try:
                return await self._io(self.executor, commit_payment, event)
            except (DataError, IntegrityError):
                raise
            except (SQLAlchemyError, OSError) as exc:
                logger.warning("[Payment] 入账待重试 room_id=%s error_type=%s", event.room_id, type(exc).__name__)
                await asyncio.sleep(delay)
                delay = min(5, delay * 2)

    def _wake_metrics(self, index):
        queue = self.metrics_queues[index]
        if queue.empty():
            queue.put_nowait(None)

    async def _finish_amount(self, index, ident, room, needs_metrics):
        delay = 0.1
        while not self._journal_fallback.is_set():
            try:
                if needs_metrics:
                    await self._io(self.journal, _mark_metrics, ident, room, index)
                    self._wake_metrics(index)
                else:
                    await self._io(self.journal, _delete, ident)
                return True
            except _JOURNAL_ERRORS as exc:
                if self.closing.is_set():
                    logger.warning("[Payment] 交易已入账，暂存记录将在重启后处理 work_id=%s", ident)
                    return False
                logger.warning("[Payment] 更新恢复日志待重试 room_id=%s error_type=%s", room, type(exc).__name__)
                try:
                    await asyncio.wait_for(self.closing.wait(), timeout=delay)
                except TimeoutError:
                    pass
                delay = min(5, delay * 2)
        return False

    async def _isolate_amount(self, ident, event, direct, stage, exc):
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

    async def _run(self, index):
        queue = self.queues[index]
        defer_journal_updates = False
        while True:
            ident, event, release = await queue.get()
            direct = ident in self._unconfirmed
            stage = "persist"
            try:
                _, needs_metrics = await self._commit_amount(event)
                if release:
                    self.slots[index].release()
                    release = False
                if direct:
                    if needs_metrics:
                        # Keep this for handoff, behind any older work in the primary journal.
                        continue
                    self._unconfirmed.pop(ident)
                else:
                    if defer_journal_updates:
                        continue
                    stage = "metrics-queue" if needs_metrics else "delete"
                    journaled = await self._finish_amount(index, ident, event.room_id, needs_metrics)
                    # Once shutdown leaves an older row unmarked, let the same shard resume in order.
                    defer_journal_updates = not journaled
                    if needs_metrics or not journaled:
                        continue
            except Exception as exc:
                await self._isolate_amount(ident, event, direct, stage, exc)
            finally:
                if release:
                    self.slots[index].release()
                queue.task_done()
            self._finished(event.room_id)

    async def _retry_metrics(self, index, executor, operation, *args):
        delay = 0.1
        while True:
            try:
                return await self._io(executor, operation, *args)
            except _METRICS_RETRYABLE as exc:
                logger.warning("[Payment] 指标待重试 shard=%s operation=%s error_type=%s",
                               index, operation.__name__, type(exc).__name__)
                await asyncio.sleep(delay)
                delay = min(5, delay * 2)

    async def _run_metrics(self, index):
        queue = self.metrics_queues[index]
        while True:
            await queue.get()
            try:
                while (entry := await self._retry_metrics(index, self.journal, _next_metrics, index)) is not None:
                    ident, event = entry
                    try:
                        await self._retry_metrics(index, self.metrics_executor, project_payment_metrics, event)
                    except Exception as exc:
                        error_type = type(exc).__name__
                        logger.error("[Payment] 指标待人工核对 room_id=%s work_id=%s error_type=%s",
                                     event.room_id, ident, error_type)
                        await self._retry_metrics(index, self.journal, _quarantine, ident, "metrics", error_type)
                    else:
                        await self._retry_metrics(index, self.journal, _delete, ident)
                    self._finished(event.room_id)
            finally:
                queue.task_done()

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
                await asyncio.gather(*(queue.join() for queue in self.metrics_queues))
        except TimeoutError:
            logger.warning("[Payment] 停机排空超时，已暂存的交易下次启动继续处理，未确认持久化 events=%s",
                           len(self._unconfirmed))
        finally:
            tasks = [*self.submissions, *self.workers, *self.metrics_workers]
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.executor.shutdown(wait=False, cancel_futures=True)
            self.journal.shutdown(wait=False, cancel_futures=True)
            self.metrics_executor.shutdown(wait=False, cancel_futures=True)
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
