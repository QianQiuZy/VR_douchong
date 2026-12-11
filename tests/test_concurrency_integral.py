import asyncio
import datetime
from types import SimpleNamespace

import pytest
from sqlalchemy.exc import SQLAlchemyError

from app import event_ingestion, metrics_runtime as metrics, monitoring_jobs as jobs, runtime_state


@pytest.fixture
def broadcast(monkeypatch):
    room, sid = 93001, 71002
    client = SimpleNamespace(room_id=room, health_snapshot=lambda: {"authenticated": True})
    start = datetime.datetime(2026, 11, 15, 18, 59, 51)
    elapsed = [0]

    def now():
        return start + datetime.timedelta(milliseconds=elapsed[0])

    for name, mapping in {
        "CURRENT_SESSIONS": {room: sid}, "LAST_STATUS": {room: 1}, "ROOM_UIDS": {room: 5},
        "ROOM_CLIENTS": {room: client}, "SESSION_ATTRIBUTION_PAUSED": set(), "WS_EVENT_BUFFERS": {},
    }.items():
        monkeypatch.setattr(runtime_state, name, mapping)
    monkeypatch.setattr(metrics, "_buckets", {})
    monkeypatch.setattr(event_ingestion, "now_local", now)
    handler = event_ingestion.MyHandler()

    def push(count, source=client, **extra):
        handler.handle(source, {"cmd": "ONLINE_RANK_COUNT", "data": {"count": count, **extra}})

    metrics.start_session(sid, room, start, integrated=True)
    return room, sid, client, now, elapsed, push


def test_opening_buffer_and_sample_lifetime(broadcast):
    room, sid, client, now, elapsed, push = broadcast
    runtime_state.SESSION_ATTRIBUTION_PAUSED.add(room)
    runtime_state.await_live_segment(room)
    elapsed[0] = -1500
    push(2000)
    elapsed[0] = 1000
    push(2, online_count=12)
    elapsed[0] = 3000
    runtime_state.SESSION_ATTRIBUTION_PAUSED.clear()
    event_ingestion.release_ws_buffer(room, now() - datetime.timedelta(seconds=3), now())
    assert metrics.concurrency_snapshot(room, sid, now()) == (12, 12, 12)
    elapsed[0] = 4000
    push(0)
    push(999, source=SimpleNamespace(room_id=room))
    push(-10)
    push(True)
    elapsed[0] = 19000
    # True zero occupies 15 seconds. API reads must neither advance the cursor nor count the tail twice.
    assert metrics.concurrency_snapshot(room, sid, now()) == (2, 12, None)
    assert metrics.concurrency_snapshot(room, sid, now()) == (2, 12, None)
    state = metrics.session_integral(sid)
    assert state.samples == 2
    assert state.covered_ms == 3000


def test_room_deadline_and_late_http_result(broadcast, monkeypatch):
    room, sid, _, now, elapsed, push = broadcast
    ticks = [14999, 15000, 30000, 30001, 45000, 45001, 60001, 60002]
    calls = []
    real_sleep = asyncio.sleep
    release = asyncio.Event()

    async def fetch(uid, rid):
        assert (uid, rid) == (5, room)
        calls.append(elapsed[0])
        if len(calls) == 1:
            await release.wait()
            return 900  # superseded by WS while this request was pending
        return None if len(calls) == 2 else 0

    async def tick(_):
        await real_sleep(0)
        if elapsed[0] == 30001:
            push(20)
            release.set()
        if not ticks:
            raise asyncio.CancelledError
        elapsed[0] = ticks.pop(0)
        await real_sleep(0)

    monkeypatch.setattr(jobs.bilibili_gateway, "fetch_contribution_count", fetch)
    monkeypatch.setattr(jobs.asyncio, "sleep", tick)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(jobs.concurrency_fallback_scheduler())
    assert calls == [15000, 45001, 60001]
    assert metrics.concurrency_snapshot(room, sid, now()) == (300000 / 15001, 20, 0)
    assert metrics.session_integral(sid).samples == 2


def test_simultaneous_ws_timeouts_stagger_http_starts(broadcast, monkeypatch):
    room, sid, _, now, elapsed, _ = broadcast
    start_ms = jobs.milliseconds(now())
    for offset in range(1, 5):
        runtime_state.CURRENT_SESSIONS[room + offset] = sid + offset
        runtime_state.LAST_STATUS[room + offset] = 1
        runtime_state.ROOM_UIDS[room + offset] = 5 + offset
        metrics.start_session(sid + offset, room + offset, now(), integrated=True)

    elapsed[0] = 15000  # All five rooms reach their WS deadline together.
    calls = []
    release = asyncio.Event()
    real_sleep = asyncio.sleep

    async def fetch(uid, rid):
        calls.append((rid, elapsed[0]))
        if rid == room:
            await release.wait()  # A slow response must not hold up the next room.
        return 12

    async def tick(seconds):
        await real_sleep(0)
        if elapsed[0] == 15000 and calls:
            metrics.observe_concurrency(sid + 1, now(), 22, websocket=True)
            runtime_state.LAST_STATUS[room + 2] = 0
        if len(calls) >= 3 or elapsed[0] >= 16000:
            release.set()
            await real_sleep(0)
            raise asyncio.CancelledError
        elapsed[0] += round(seconds * 1000)

    monkeypatch.setattr(jobs.bilibili_gateway, "fetch_contribution_count", fetch)
    monkeypatch.setattr(jobs.asyncio, "sleep", tick)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(jobs.concurrency_fallback_scheduler())

    assert calls == [(room, 15000), (room + 3, 15100), (room + 4, 15200)]
    for rid, request_ms in calls:
        state = metrics.session_integral(runtime_state.CURRENT_SESSIONS[rid])
        assert state.due_ms == start_ms + request_ms + 15000
        assert state.samples == 1


def test_bucket_close_retries_pending_integral_before_forgetting_peak(broadcast, monkeypatch):
    room, sid, _, now, elapsed, push = broadcast
    elapsed[0] = 899000
    push(250)
    elapsed[0] = 901000
    # Last value spans the boundary without another packet in the second bucket.
    attempts = []
    def save(**row):
        attempts.append(row)
        return row["bucket_index"] == 1 or len(attempts) > 2

    monkeypatch.setattr(metrics.LiveSession15mStats, "upsert", save)
    monkeypatch.setattr(metrics, "_failed_writes", {})
    with pytest.raises(SQLAlchemyError, match="checkpoint pending"):
        metrics.flush_session(sid, now())
    assert metrics.concurrency_snapshot(room, sid, now()) == (250, 250, 250)
    metrics.retry_failed_buckets()
    metrics.flush_session(sid, now())
    assert metrics.session_integral(sid) is None
    assert [(r["bucket_index"], r["concurrency_area_ms"], r["sample_count"], r["max_concurrency"])
            for r in attempts] == [(0, 250000, 1, 250), (1, 250000, 0, 250)] * 2


def test_ws_bucket_rotation_defers_sql_until_checkpoint(broadcast, monkeypatch):
    _, sid, _, now, elapsed, push = broadcast
    writes = []
    monkeypatch.setattr(metrics, "_failed_writes", {})
    monkeypatch.setattr(metrics.LiveSession15mStats, "upsert", lambda **row: writes.append(row) or True)
    elapsed[0] = 899000
    push(100)
    elapsed[0] = 902000
    push(200)
    assert writes == []
    elapsed[0] = 903000
    metrics.checkpoint_session(sid, now())
    assert [(row["concurrency_area_ms"], row["concurrency_covered_ms"], row["sample_count"])
            for row in writes] == [(100000, 1000, 1), (400000, 3000, 1)]
