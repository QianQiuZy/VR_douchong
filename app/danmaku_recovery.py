"""Durable, per-room FIFO for danmaku left at a collector handoff."""

from __future__ import annotations

import asyncio
import datetime
import json
import logging
import sqlite3
import threading
import time
from collections import Counter
from contextlib import closing
from dataclasses import asdict, replace
from pathlib import Path
from uuid import uuid4

import redis

from . import Audience, DanmakuBucketTarget, DanmakuCounts, PendingDanmaku, SenderBatch, danmaku_metrics, runtime_state
from .models import LiveSession, LiveSession15mStats, RoomStatsMonthly

logger = logging.getLogger(__name__)
_worker: threading.Thread | None = None
_captures: dict[int, asyncio.Task] = {}
_async_capture = False
_stop_capture = asyncio.Event()


def connect_journal(path: Path) -> sqlite3.Connection:
    """Use one WAL sidecar for recovery producers and replay readers."""
    connection = sqlite3.connect(path, timeout=5)
    try:
        if connection.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
            connection.execute("PRAGMA journal_mode=WAL")
        return connection
    except sqlite3.Error:
        connection.close()
        raise


def journal_path() -> Path:
    return Path(runtime_state.ROOMS_JSON_PATH).with_suffix(".danmaku.sqlite3")


def refresh_rooms() -> None:
    path = journal_path()
    if path.exists():
        uri = f"{path.resolve().as_uri()}?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=5)) as db:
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
            yield room, uuid4().hex, json.dumps(data, separators=(",", ":"))


def _store_batches(batches, merge_write=False) -> None:
    path = journal_path()
    path.touch(mode=0o600, exist_ok=True)
    with closing(connect_journal(path)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("CREATE TABLE IF NOT EXISTS journal (id TEXT NOT NULL)")
        db.execute("INSERT INTO journal SELECT ? WHERE NOT EXISTS (SELECT 1 FROM journal)", (uuid4().hex,))
        db.execute("CREATE TABLE IF NOT EXISTS batch (seq INTEGER PRIMARY KEY, room INTEGER NOT NULL, "
                   "token TEXT NOT NULL, data TEXT NOT NULL)")
        db.execute("CREATE INDEX IF NOT EXISTS batch_room_seq ON batch(room, seq)")
        for room, pending in batches.items():
            db.executemany("INSERT INTO batch(room,token,data) VALUES(?,?,?)", _rows(room if room < 2**63 else f"u{room}", pending, merge_write))


def capture(rooms) -> None:
    """Commit before releasing RAM. A later shutdown appends behind earlier rows."""
    batches = {room: runtime_state.DANMAKU_PENDING[room] for room in rooms if room in runtime_state.DANMAKU_PENDING}
    if not batches:
        return
    _store_batches(batches)
    runtime_state.DANMAKU_RECOVERY_ROOMS.update(batches)
    for room in batches:
        del runtime_state.DANMAKU_PENDING[room]


def start_collection() -> None:
    global _async_capture, _stop_capture
    _stop_capture = asyncio.Event()
    _async_capture = True


def schedule_capture(room_id: int) -> bool:
    if not _async_capture:
        return False
    if room_id in _captures:
        return True
    pending = runtime_state.DANMAKU_PENDING.pop(room_id, None)
    if pending is None:
        return True
    runtime_state.DANMAKU_RECOVERY_ROOMS.add(room_id)

    async def persist():
        delay = 0.1
        while True:
            try:
                await asyncio.to_thread(_store_batches, {room_id: pending}, True)
                return
            except (OSError, sqlite3.Error) as exc:
                logger.warning("[DanmakuRecovery] 待暂存 room_id=%s error_type=%s", room_id, type(exc).__name__)
                try:
                    await asyncio.wait_for(_stop_capture.wait(), timeout=delay)
                except TimeoutError:
                    delay = min(5, delay * 2)
                else:
                    return pending

    task = asyncio.create_task(persist(), name=f"danmaku-journal-{room_id}")
    _captures[room_id] = task
    task.add_done_callback(lambda _: _captures.pop(room_id, None))
    return True


async def stop_collection(timeout: float = 6) -> dict[int, PendingDanmaku]:
    """Return definitely unwritten batches for the shutdown SQL fallback."""
    global _async_capture
    _async_capture = False
    captures = _captures.copy()
    if not captures:
        return {}
    done, waiting = await asyncio.wait(captures.values(), timeout=timeout)
    _stop_capture.set()
    if waiting:
        stopped, waiting = await asyncio.wait(waiting, timeout=0.1)
        done.update(stopped)
    if waiting:
        # An ongoing SQLite commit may succeed after the deadline. Do not
        # deliver its batch to SQL separately while the result is unknown.
        logger.error("[DanmakuRecovery] 停机暂存超时 rooms=%s",
                     sorted(room for room, task in captures.items() if task in waiting))
    unwritten = {}
    for room, task in captures.items():
        if task not in done or task.cancelled():
            continue
        if error := task.exception():
            logger.error("[DanmakuRecovery] 暂存结果未确认 room_id=%s error_type=%s", room, type(error).__name__)
        elif (batch := task.result()) is not None:
            unwritten[room] = batch
    return unwritten


def _deliver(db, stream, seq, room, token, data, deadline):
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
        with db:
            db.execute("UPDATE batch SET data=? WHERE seq=?", (json.dumps(data), seq))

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
    if done:
        with db:
            db.execute("DELETE FROM batch WHERE seq=?", (seq,))
    return done


def replay(path: Path, deadline: float) -> None:
    """A failed room retains its order; independent rooms can continue."""
    try:
        with closing(connect_journal(path)) as db:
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
