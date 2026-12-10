"""Durable, per-room FIFO for danmaku left at a collector handoff."""

from __future__ import annotations

import asyncio
import datetime
import json
import logging
import sqlite3
import threading
import time
from collections import Counter, deque
from contextlib import closing, nullcontext
from dataclasses import asdict, replace
from pathlib import Path
from uuid import uuid4

import redis
from sqlalchemy.exc import SQLAlchemyError

from . import Audience, DanmakuBucketTarget, DanmakuCounts, PendingDanmaku, SenderBatch, danmaku_metrics, runtime_state
from . import collection_journal, config
from .collection_journal import (
    BATCH_INSERT, PRIMARY_BUSY_TIMEOUT, connect_journal, journal_path, prepare_danmaku,
    primary_write, write_journal,
)
from .models import LiveSession, LiveSession15mStats, RoomStatsMonthly

logger = logging.getLogger(__name__)
_worker: threading.Thread | None = None
_captures: dict[int, deque[PendingDanmaku]] = {}
_capture_task: asyncio.Task | None = None
_async_capture = False
_stop_capture = asyncio.Event()


def refresh_rooms() -> None:
    path = journal_path()
    if path.exists():
        uri = f"{path.resolve().as_uri()}?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=PRIMARY_BUSY_TIMEOUT)) as db:
            initialized = db.execute("SELECT 1 FROM sqlite_master WHERE name='batch'").fetchone()
            rooms = {int(str(row[0]).removeprefix("u")) for row in db.execute("SELECT DISTINCT room FROM batch")} if initialized else set()
    else:
        rooms = set()
    rooms.update(_captures)
    runtime_state.DANMAKU_RECOVERY_ROOMS.difference_update(runtime_state.DANMAKU_RECOVERY_ROOMS - rooms)
    runtime_state.DANMAKU_RECOVERY_ROOMS.update(rooms)


def _rows(room, pending, merge_write=False):
    for items in (pending.monthly, pending.sessions, pending.buckets):
        for key, counts in items.items():
            if isinstance(key, DanmakuBucketTarget):
                kind, target, start = "bucket", asdict(key), key.start_time
                target["start_time"] = start.isoformat()
                target["end_time"] = key.end_time.isoformat()
            elif isinstance(key, str):
                kind, target, start = "month", key, danmaku_metrics.month_start(key)
            else:
                kind, target = "session", key
                start = pending.session_starts.get(key, datetime.datetime.min)
            batches = [dict(token=batch.token, counts=dict(batch.counts))
                       for store in (pending.retry, pending.senders) if (batch := store.get(key))]
            audience = pending.results.get(key, counts.audience)
            data = dict(kind=kind, target=target, start=start.isoformat(), counts=asdict(counts),
                        audience=asdict(audience) if audience else None, batches=batches, merge_write=merge_write)
            yield room if room < 2**63 else f"u{room}", uuid4().hex, json.dumps(data, separators=(",", ":"))


def _store_batches(batches, merge_write=False) -> None:
    _append_rows([row for room, pending in batches for row in _rows(room, pending, merge_write)])


def _append_rows(rows) -> None:
    with write_journal() as db:
        prepare_danmaku(db)
        db.executemany(BATCH_INSERT, rows)


def capture(rooms) -> None:
    """Commit before releasing RAM. A later shutdown appends behind earlier rows."""
    batches = {room: runtime_state.DANMAKU_PENDING[room] for room in rooms if room in runtime_state.DANMAKU_PENDING}
    if not batches:
        return
    _store_batches(batches.items())
    runtime_state.DANMAKU_RECOVERY_ROOMS.update(batches)
    for room in batches:
        del runtime_state.DANMAKU_PENDING[room]


def start_collection() -> None:
    global _async_capture, _stop_capture
    _stop_capture = asyncio.Event()
    _async_capture = True


def schedule_capture(room_id: int) -> bool:
    global _capture_task
    if not _async_capture:
        return False
    pending = runtime_state.DANMAKU_PENDING.pop(room_id, None)
    if pending is None:
        return True
    runtime_state.DANMAKU_RECOVERY_ROOMS.add(room_id)
    _captures.setdefault(room_id, deque()).append(pending)
    if _capture_task is None or _capture_task.done():
        _capture_task = asyncio.create_task(_persist_captures(), name="danmaku-journal")
    return True


async def _persist_captures() -> None:
    delay = 0.1
    while _captures and not _stop_capture.is_set():
        # Snapshot the FIFO heads before awaiting I/O. Appends during the write stay in the queue.
        batches = [(room, batch) for room, queue in _captures.items() for batch in queue]
        try:
            await asyncio.to_thread(_store_batches, batches, True)
        except (OSError, sqlite3.Error) as exc:
            logger.warning("[DanmakuRecovery] 待暂存 batches=%s error_type=%s", len(batches), type(exc).__name__)
            try:
                await asyncio.wait_for(_stop_capture.wait(), timeout=delay)
            except TimeoutError:
                delay = min(5, delay * 2)
            continue
        for room, _ in batches:
            queue = _captures[room]
            queue.popleft()
            if not queue:
                del _captures[room]
        delay = 0.1


async def stop_collection(
    timeout: float = config.JOURNAL_SHUTDOWN_TIMEOUT_SECONDS,
) -> dict[int, deque[PendingDanmaku]]:
    """Return definitely unwritten batches for the shutdown SQL fallback."""
    global _async_capture, _capture_task
    _async_capture = False
    if _capture_task is not None:
        await asyncio.wait((_capture_task,), timeout=timeout)
        _stop_capture.set()
        # The final SQLite attempt must report whether its transaction committed.
        await _capture_task
        _capture_task = None
    unwritten = _captures.copy()
    _captures.clear()
    return unwritten


def _deliver(db, stream, seq, room, token, data, deadline, *, handoff=False):
    stream = data.get("shutdown_stream", stream)
    table, column = ("handoff", "body") if handoff else ("batch", "data")
    kind, target = data["kind"], data["target"]
    if kind == "bucket":
        target = DanmakuBucketTarget(**{**target,
            "start_time": datetime.datetime.fromisoformat(target["start_time"]),
            "end_time": datetime.datetime.fromisoformat(target["end_time"])})
        scope_key = f"bucket:{target.session_id}:{target.bucket_index}"
    elif kind == "session":
        scope_key = f"session:{target}"
    else:
        scope_key = f"month:{target}:{room}"
    scope = danmaku_metrics.Scope(scope_key, datetime.datetime.fromisoformat(data["start"]), kind != "bucket")
    def save(counts, phase):
        counts = replace(counts, replay_cursor=(f"{stream}:{room}:{phase}", token))
        if kind == "month":
            return RoomStatsMonthly.add_danmaku_counts(room, target, counts)
        if kind == "session":
            return LiveSession.add_danmaku_by_id(target, counts)
        return LiveSession15mStats.add_danmaku_counts(target, counts)

    def checkpoint():
        if db is not None:
            with (nullcontext() if handoff else primary_write()), db:
                db.execute(f"UPDATE {table} SET {column}=? WHERE seq=?", (json.dumps(data), seq))

    if not data.get("merge_write") and data["counts"]["total"]:
        # Finish the original v1.2.0 two-phase journal format on upgrade.
        if not save(DanmakuCounts(**data["counts"]), "t"):
            return False
        data["counts"] = asdict(DanmakuCounts())
        checkpoint()
    while data["batches"]:
        if time.monotonic() >= deadline:
            return False
        raw = data["batches"][0]
        batch = SenderBatch(Counter({int(uid): n for uid, n in raw["counts"].items()}), raw["token"])
        try:
            audience = danmaku_metrics.record(scope, batch)
        except redis.RedisError:
            # Preserve the raw counters through an outage. Sender detail is
            # still pending and will be applied by a separate idempotent phase.
            if data["counts"]["total"] and save(DanmakuCounts(**data["counts"]), "t"):
                data["counts"] = asdict(DanmakuCounts())
                checkpoint()
            raise
        data["audience"] = asdict(audience) if audience is not None else None
        data["batches"].pop(0)
        checkpoint()
    if time.monotonic() >= deadline:
        return False
    audience = Audience(**data["audience"]) if data["audience"] is not None else None
    raw_counts = DanmakuCounts(**data["counts"])
    if raw_counts.total:
        done = save(replace(raw_counts, audience=audience), "t")
    else:
        done = audience is None or save(DanmakuCounts(audience=audience), "a")
    if done and db is not None:
        with (nullcontext() if handoff else primary_write()), db:
            db.execute(f"DELETE FROM {table} WHERE seq=?", (seq,))
    return done


def finish_pending(unwritten: dict[int, deque[PendingDanmaku]]) -> None:
    """Persist all captured batches before any newer batch still in the room buffer."""
    batches = [(room, batch) for room, queue in unwritten.items() for batch in queue]
    batches.extend(runtime_state.DANMAKU_PENDING.items())
    if not batches:
        return
    rows = [row for room, pending in batches for row in _rows(room, pending, merge_write=True)]
    # Shutdown owns these rows from here. A later metric checkpoint must not resubmit a partial success.
    runtime_state.DANMAKU_PENDING.clear()
    try:
        _append_rows(rows)
        runtime_state.DANMAKU_RECOVERY_ROOMS.update(room for room, _ in batches)
    except (OSError, sqlite3.Error):
        _finish_without_primary(rows)


def _finish_without_primary(rows) -> None:
    # Older durable rows own the Redis and SQL retry cursors until they finish.
    try:
        refresh_rooms()
        blocked = set(runtime_state.DANMAKU_RECOVERY_ROOMS)
    except (OSError, sqlite3.Error):
        blocked = {int(str(room).removeprefix("u")) for room, _, _ in rows}
    # Persist the same stream and token before attempting SQL. A slow or unacknowledged commit
    # can outlive the shutdown budget and be safely resumed by the next collector.
    stream = uuid4().hex
    work = []
    for room, token, body in rows:
        data = json.loads(body)
        data["shutdown_stream"] = stream
        work.append((room, token, json.dumps(data, separators=(",", ":"))))
    durable = True
    try:
        collection_journal.save_handoff("danmaku", work)
    except (OSError, sqlite3.Error) as exc:
        durable = False
        logger.warning("[DanmakuRecovery] 独立停机日志不可写，尝试直接补写 error_type=%s", type(exc).__name__)

    remaining = {token: room for room, token, _ in work}
    deadline = time.monotonic() + config.JOURNAL_SHUTDOWN_TIMEOUT_SECONDS

    def drain_work():
        try:
            connection = closing(connect_journal(collection_journal.handoff_path())) if durable else nullcontext()
            with connection as db:
                if db is None:
                    entries = ((None, *row) for row in work)
                else:
                    entries = db.execute(
                        "SELECT seq,room,token,body FROM handoff WHERE kind='danmaku' ORDER BY seq"
                    ).fetchall()
                for seq, room_key, token, body in entries:
                    if time.monotonic() >= deadline:
                        break
                    room = int(str(room_key).removeprefix("u"))
                    if room in blocked:
                        continue
                    try:
                        if _deliver(db, stream, seq, room, token, json.loads(body), deadline, handoff=durable):
                            remaining.pop(token, None)
                            continue
                    except (redis.RedisError, SQLAlchemyError, OSError) as exc:
                        logger.warning("[DanmakuRecovery] 直接补写待恢复 room_id=%s error_type=%s", room, type(exc).__name__)
                    blocked.add(room)
        except (sqlite3.Error, OSError) as exc:
            logger.error("[DanmakuRecovery] 停机日志补写中断 error_type=%s", type(exc).__name__)

    worker = threading.Thread(target=drain_work, name="danmaku-shutdown", daemon=True)
    worker.start()
    worker.join(max(0, deadline - time.monotonic()))
    if remaining:
        rooms = sorted({int(str(room).removeprefix("u")) for room in remaining.copy().values()})
        if durable:
            logger.warning("[DanmakuRecovery] 独立停机日志待恢复 rooms=%s", rooms)
        else:
            logger.error("[DanmakuRecovery] 两条日志及直接补写均未确认 rooms=%s", rooms)


def replay(path: Path, deadline: float) -> None:
    """A failed room retains its order; independent rooms can continue."""
    try:
        with closing(sqlite3.connect(path, timeout=PRIMARY_BUSY_TIMEOUT)) as db:
            if not db.execute("SELECT 1 FROM sqlite_master WHERE name='journal'").fetchone():
                return
            stream, = db.execute("SELECT id FROM journal").fetchone()
            rooms = [r for r, in db.execute("SELECT DISTINCT room FROM batch ORDER BY room")]
            for room in rooms:
                while time.monotonic() < deadline:
                    row = db.execute("SELECT seq,token,data FROM batch WHERE room=? ORDER BY seq LIMIT 1",
                                     (room,)).fetchone()
                    if row is None:
                        break
                    seq, token, data = row
                    try:
                        if not _deliver(db, stream, seq, int(str(room).removeprefix("u")), token, json.loads(data), deadline):
                            break
                    except redis.RedisError as exc:
                        logger.warning("[DanmakuRecovery] room=%s 等待 Redis error_type=%s", room, type(exc).__name__)
                        break
    except Exception:
        logger.exception("[DanmakuRecovery] 恢复中断，保留本地批次")


async def drain(seconds: float) -> None:
    """The journal is already durable. A slow dependency cannot hold up shutdown."""
    global _worker
    if not runtime_state.DANMAKU_RECOVERY_ROOMS:
        return
    deadline = time.monotonic() + seconds
    next_attempt = 0.0
    try:
        while runtime_state.DANMAKU_RECOVERY_ROOMS and time.monotonic() < deadline:
            if _worker is None or not _worker.is_alive():
                refresh_rooms()
                if not runtime_state.DANMAKU_RECOVERY_ROOMS:
                    return
                if time.monotonic() >= next_attempt:
                    _worker = threading.Thread(target=replay, args=(journal_path(), deadline),
                                               name="danmaku-recovery", daemon=True)
                    _worker.start()
                    next_attempt = time.monotonic() + 1
            await asyncio.sleep(min(0.25, max(0, deadline - time.monotonic())))
        if _worker is None or not _worker.is_alive():
            refresh_rooms()
    except (OSError, sqlite3.Error) as exc:
        logger.warning("[DanmakuRecovery] 暂存日志暂不可读 error_type=%s", type(exc).__name__)


async def retry_scheduler() -> None:
    while True:
        if runtime_state.DANMAKU_RECOVERY_ROOMS:
            await drain(5)
        await asyncio.sleep(15)
