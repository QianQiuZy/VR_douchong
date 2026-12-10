import asyncio
import datetime
import json
import sqlite3
import threading
import time
from collections import deque
from contextlib import closing

import pytest

from app import DanmakuCounts, PendingDanmaku, collection_journal, danmaku_recovery as recovery, runtime_state


def pending_room(room, uid=100):
    pending = PendingDanmaku()
    pending.add(datetime.datetime(2026, 2, 1), DanmakuCounts.from_privilege_type(0), None, uid=uid)
    runtime_state.DANMAKU_PENDING[room] = pending
    return pending


def stored_uids():
    with closing(sqlite3.connect(recovery.journal_path())) as db:
        return [(room, list(json.loads(data)["batches"][0]["counts"]))
                for room, data in db.execute("SELECT room,data FROM batch ORDER BY seq")]


def test_failed_handoff_preserves_ram(tmp_path, monkeypatch):
    monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {})
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "missing" / "rooms.json"))
    pending_room(7)
    with pytest.raises(OSError):
        recovery.capture([7])
    assert runtime_state.DANMAKU_PENDING[7].monthly["202602"].total == 1
    assert not runtime_state.DANMAKU_RECOVERY_ROOMS


def test_stop_collection_waits_for_a_captured_batch_to_be_journaled(tmp_path, monkeypatch):
    monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {})
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
    pending_room(7)
    original_store = recovery._store_batches
    attempted = threading.Event()
    writable = threading.Event()

    def store(batches, merge_write):
        if not writable.is_set():
            attempted.set()
            raise sqlite3.OperationalError("journal busy")
        original_store(batches, merge_write)

    monkeypatch.setattr(recovery, "_store_batches", store)

    async def exercise():
        recovery.start_collection()
        assert recovery.schedule_capture(7)
        assert not runtime_state.DANMAKU_PENDING
        shutdown = asyncio.create_task(recovery.stop_collection())
        try:
            assert await asyncio.to_thread(attempted.wait, 2)
            assert not shutdown.done()
            assert not recovery.schedule_capture(8)
        finally:
            writable.set()
            await asyncio.wait_for(shutdown, timeout=2)

    asyncio.run(exercise())
    runtime_state.DANMAKU_RECOVERY_ROOMS.clear()
    recovery.refresh_rooms()
    assert runtime_state.DANMAKU_RECOVERY_ROOMS == {7}


def test_shutdown_deadline_keeps_work_for_next_process(tmp_path, monkeypatch):
    monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {})
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
    monkeypatch.setattr(recovery, "_worker", None)
    pending_room(7)
    recovery.capture([7])
    started = threading.Event()
    release = threading.Event()

    def unavailable(path, deadline):
        started.set()
        release.wait(3)

    monkeypatch.setattr(recovery, "replay", unavailable)
    try:
        begin = time.monotonic()
        asyncio.run(recovery.drain(0.1))
        assert time.monotonic() - begin < 1
        assert started.is_set() and recovery._worker.is_alive()
        runtime_state.DANMAKU_RECOVERY_ROOMS.clear()
        recovery.refresh_rooms()
        assert runtime_state.DANMAKU_RECOVERY_ROOMS == {7}
    finally:
        release.set()
        if recovery._worker:
            recovery._worker.join(1)


def test_stop_collection_returns_unwritten_batch_for_database_fallback(tmp_path, monkeypatch):
    from app import monitoring_jobs

    monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {})
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
    pending_room(7)
    batch = runtime_state.DANMAKU_PENDING[7]

    def unwritable(*_):
        raise sqlite3.OperationalError("permanent journal failure")

    committed = []

    def save(room, month, counts):
        committed.append((room, month, counts.total))
        return True

    monkeypatch.setattr(recovery, "_store_batches", unwritable)
    monkeypatch.setattr(recovery.RoomStatsMonthly, "add_danmaku_counts", save)

    async def exercise():
        recovery.start_collection()
        assert recovery.schedule_capture(7)
        failed = await asyncio.wait_for(recovery.stop_collection(timeout=0.02), timeout=1)
        assert failed == {7: deque([batch])}
        await recovery.drain(0.5)
        assert 7 not in runtime_state.DANMAKU_RECOVERY_ROOMS
        monitoring_jobs.persist_danmaku_batch(7, failed[7][0])

    asyncio.run(exercise())
    assert committed == [(7, "202602", 1)]
    assert batch.is_empty()


def test_same_tick_room_captures_share_a_transaction_and_initialize_each_journal(tmp_path, monkeypatch):
    monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {})
    statements = {}
    connect = collection_journal.connect_journal

    def traced(path, *, timeout):
        db = connect(path, timeout=timeout)
        db.set_trace_callback(statements.setdefault(path, []).append)
        return db

    monkeypatch.setattr(collection_journal, "connect_journal", traced)

    async def flush(rooms):
        recovery.start_collection()
        for room in rooms:
            pending_room(room, room)
            assert recovery.schedule_capture(room)
        assert await recovery.stop_collection() == {}

    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "first.json"))
    asyncio.run(flush([7, 8, 9]))
    first = recovery.journal_path()
    assert stored_uids() == [(7, ["7"]), (8, ["8"]), (9, ["9"])]
    assert statements[first].count("BEGIN IMMEDIATE") == statements[first].count("COMMIT") == 1
    asyncio.run(flush([10, 11]))
    assert statements[first].count("BEGIN IMMEDIATE") == statements[first].count("COMMIT") == 2
    assert sum(sql.startswith("CREATE TABLE IF NOT EXISTS batch") for sql in statements[first]) == 1

    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "second.json"))
    asyncio.run(flush([12, 13]))
    assert stored_uids() == [(12, ["12"]), (13, ["13"])]
    assert statements[recovery.journal_path()].count("COMMIT") == 1


@pytest.mark.parametrize("shutdown_timeout", [False, True])
def test_capture_appends_new_room_work_during_retry(tmp_path, monkeypatch, shutdown_timeout):
    from app import monitoring_jobs

    monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {})
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
    pending_room(7, 99)
    recovery.capture([7])
    store = recovery._store_batches
    attempted = threading.Event()
    writable = threading.Event()

    def busy(batches, merge_write):
        if not writable.is_set():
            attempted.set()
            raise sqlite3.OperationalError("journal busy")
        store(batches, merge_write)

    monkeypatch.setattr(recovery, "_store_batches", busy)

    async def flush():
        recovery.start_collection()
        first = pending_room(7, 100)
        assert recovery.schedule_capture(7)
        assert await asyncio.to_thread(attempted.wait, 2)
        second = pending_room(7, 101)
        monitoring_jobs.flush_pending_danmaku_for_room(7)
        assert 7 not in runtime_state.DANMAKU_PENDING
        if not shutdown_timeout:
            writable.set()
            assert await recovery.stop_collection(timeout=2) == {}
            return
        held = await asyncio.wait_for(recovery.stop_collection(timeout=0.02), timeout=1)
        assert held == {7: deque([first, second])}
        pending_room(7, 102)
        with closing(collection_journal.connect_journal(recovery.journal_path())) as db:
            db.execute("BEGIN IMMEDIATE")
            await asyncio.wait_for(asyncio.to_thread(recovery.finish_pending, held), timeout=2)
        collection_journal.restore_handoff()
        assert not runtime_state.DANMAKU_PENDING

    asyncio.run(flush())
    expected = [(7, [str(uid)]) for uid in range(99, 103 if shutdown_timeout else 102)]
    assert stored_uids() == expected
