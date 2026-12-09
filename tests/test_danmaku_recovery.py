import asyncio
import datetime
import sqlite3
import threading
import time

import pytest

from app import DanmakuCounts, PendingDanmaku, danmaku_recovery as recovery, runtime_state


def pending_room(room):
    pending = PendingDanmaku()
    pending.add(datetime.datetime(2026, 2, 1), DanmakuCounts.from_privilege_type(0), None, uid=100)
    runtime_state.DANMAKU_PENDING[room] = pending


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
        assert failed == {7: batch}
        await recovery.drain(0.5)
        assert 7 not in runtime_state.DANMAKU_RECOVERY_ROOMS
        monitoring_jobs.persist_danmaku_batch(7, failed[7])

    asyncio.run(exercise())
    assert committed == [(7, "202602", 1)]
    assert batch.is_empty()
