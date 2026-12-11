import asyncio
import datetime
import json
import time
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import anyio
import pytest

from app import bilibili_gateway, bootstrap, event_ingestion, metrics_runtime, monitoring_jobs, room_lifecycle, runtime_state
from app.blivedm.clients.ws_base import InitError


@pytest.fixture(autouse=True)
def isolate_startup(monkeypatch):
    for name in ("LAST_STATUS", "CURRENT_SESSIONS", "STREAM_STARTS", "LIVE_INFO", "CONCURRENCY_CACHE",
                 "PENDING_SESSION_ENDS", "LOCKED_ROOM_UNTIL", "FORCED_OFFLINE_AT"):
        monkeypatch.setattr(runtime_state, name, {})
    monkeypatch.setattr(runtime_state, "ROOMS_AWAITING_FIRST_AUTH", set())
    monkeypatch.setattr(runtime_state, "STARTUP_ATTENTION_READY", asyncio.Event())
    monkeypatch.setattr(runtime_state, "ATTENTION_QUEUE", asyncio.Queue())
    monkeypatch.setattr(runtime_state, "GUARD_FANS_QUEUE", asyncio.Queue())
    monkeypatch.setattr(metrics_runtime, "_buckets", {})
    monkeypatch.setattr(monitoring_jobs.LiveSession, "find_open_session", lambda room, **kwargs: None)
    monkeypatch.setattr(monitoring_jobs.LiveSession, "open_room_ids", lambda rooms: set())
    monkeypatch.setattr(monitoring_jobs.LiveSession, "start_session", lambda room, *_: room)
    monkeypatch.setattr(runtime_state, "aiohttp_session", object())


@pytest.mark.parametrize(("offline_status", "live_time"), [
    (0, "2017-07-14 10:40:00"), (2, "2017-07-14 10:40:00"), (0, None),
])
def test_poll_and_connections_run_together_and_newly_live_room_gets_next_slot(monkeypatch, offline_status, live_time):
    async def scenario():
        first_request = asyncio.Event()
        first_connected = asyncio.Event()
        live_observed = asyncio.Event()
        authenticated = []
        started = []
        rooms = [10, 20, 30, 40]
        monkeypatch.setattr(monitoring_jobs.room_config, "get_room_ids", lambda: rooms)
        monkeypatch.setattr(runtime_state, "ROOM_UIDS", {r: r for r in rooms})
        monkeypatch.setattr(runtime_state, "ROOM_CLIENTS", {})

        async def fetch(room_ids):
            first_request.set()
            await first_connected.wait()
            return {str(room): {"room_id": room, "uid": room, "live_status": 1 if room == 30 else offline_status,
                                "live_time": live_time, "title": f"room {room}"} for room in room_ids}

        async def start(room):
            assert first_request.is_set()
            started.append(room)
            async def authenticate():
                authenticated.append(room)
            runtime_state.ROOM_CLIENTS[room] = SimpleNamespace(wait_connected=authenticate)
            if room == 10:
                first_connected.set()
            if room == 20:
                assert 30 in authenticated

        async def wait(seconds):
            if seconds == 3 and started == [10]:
                await live_observed.wait()
            elif runtime_state.LIVE_INFO.get(30, {}).get("title"):
                live_observed.set()
            await anyio.lowlevel.checkpoint()

        monkeypatch.setattr(bilibili_gateway, "fetch_status_batch", fetch)
        monkeypatch.setattr(monitoring_jobs, "start_client", start)
        monkeypatch.setattr(asyncio, "sleep", wait)
        with anyio.fail_after(2):
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(monitoring_jobs.run_clients_loop)
                await runtime_state.STARTUP_ATTENTION_READY.wait()
                assert started == [10, 30, 20, 40]
                assert sorted(authenticated) == rooms
                expected = {10: 0, 20: 0, 40: 0}
                if live_time:
                    expected[30] = 1
                else:
                    assert runtime_state.event_session(30) is None
                assert runtime_state.LAST_STATUS == expected
                assert runtime_state.LIVE_INFO[30]["title"] == "room 30"
                tasks.cancel_scope.cancel()
    asyncio.run(scenario())


def test_detail_fallback_polls_one_room_at_a_time_including_failures_and_round_boundary(monkeypatch):
    rooms = [10, 20, 30]
    events = []
    monkeypatch.setattr(monitoring_jobs.room_config, "get_room_ids", lambda: rooms)
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {r: r for r in rooms})

    @asynccontextmanager
    async def get(url, *, trace_request_ctx, **kwargs):
        assert trace_request_ctx == "live_status"
        room = int(url.split("room_id=")[1])
        assert url == f"https://api.live.bilibili.com/room/v1/Room/get_info?room_id={room}"
        events.append(room)
        if room == 20:
            raise TimeoutError
        payload = {"code": 0, "data": {"room_id": room, "uid": room, "live_status": 1 if room == 10 else 2,
                   "live_time": "2017-07-14 10:40:00", "title": f"title {len(events)}"}}
        yield SimpleNamespace(status=200, json=AsyncMock(return_value=payload))

    async def wait(seconds):
        events.append(("wait", seconds))
        if len(events) == 8:
            raise asyncio.CancelledError

    monkeypatch.setattr(runtime_state, "aiohttp_session", SimpleNamespace(get=get))
    monkeypatch.setattr(asyncio, "sleep", wait)
    poller = monitoring_jobs.LiveStatusPoller(
        lambda room, info, detail: monitoring_jobs._observe_room_status(room, info, None, {}, detail=detail)
    )
    poller.detail.add(rooms)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(poller.poll_details())
    assert events == [10, ("wait", 1), 20, ("wait", 1), 30, ("wait", 1), 10, ("wait", 1)]
    assert runtime_state.LAST_STATUS == {10: 1, 30: 0}
    assert runtime_state.LIVE_INFO[10]["title"] == "title 7"
    assert runtime_state.LIVE_INFO[30]["title"] == "title 5"


def test_startup_uses_connection_uid_and_waits_for_auth_before_refreshing_attention(monkeypatch, tmp_path):
    cache = tmp_path / "psp_rooms.uids.json"
    cache.write_text('{"10": 100, "20": false, "99": 990}', encoding="utf-8")
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "psp_rooms.json"))
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {})
    monkeypatch.setattr(runtime_state, "ROOM_CLIENTS", {})
    monkeypatch.setattr(monitoring_jobs.room_config, "get_room_ids", lambda: [10, 20])

    async def scenario():
        waiting = asyncio.Event()
        authenticated = asyncio.Event()
        sweep_complete = asyncio.Event()
        refresh_finished = asyncio.Event()
        status_requests, other_requests, saved = [], [], []

        async def batch(rooms):
            if sweep_complete.is_set():
                await asyncio.Event().wait()
            status_requests.append(rooms)
            if 20 in runtime_state.ROOM_UIDS:
                sweep_complete.set()
            return {str(room): {"room_id": room, "uid": room * 10, "live_status": 0} for room in rooms}

        async def fetch(room):
            other_requests.append(room)
            return {"room_id": room, "uid": room * 10, "live_status": 0, "attention": room * 100}

        async def start(room):
            async def authenticate():
                if room == 20:
                    waiting.set()
                    await authenticated.wait()
            runtime_state.ROOM_CLIENTS[room] = SimpleNamespace(wait_connected=authenticate, room_owner_uid=room * 10)

        def save(room, *, attention):
            saved.append((room, attention))
            if room == 20:
                refresh_finished.set()

        async def tick(seconds):
            await anyio.lowlevel.checkpoint()

        monkeypatch.setattr(bilibili_gateway, "_fetch_room_info", fetch)
        monkeypatch.setattr(bilibili_gateway, "fetch_status_batch", batch)
        monkeypatch.setattr(bilibili_gateway.RoomInfo, "upsert", save)
        monkeypatch.setattr(bilibili_gateway, "fetch_guard_counts", AsyncMock(return_value=None))
        monkeypatch.setattr(bilibili_gateway, "fetch_fans_count", AsyncMock(return_value=None))
        monkeypatch.setattr(monitoring_jobs, "start_client", start)
        monkeypatch.setattr(asyncio, "sleep", tick)
        monitoring_jobs.load_cached_room_uids()
        assert runtime_state.ROOM_UIDS == {10: 100}
        with anyio.fail_after(2):
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(bootstrap._run_clients_and_attention, runtime_state.STARTUP_ATTENTION_READY)
                await waiting.wait()
                await sweep_complete.wait()
                assert all(batch == [10, 20] for batch in status_requests)
                assert other_requests == saved == []
                assert json.loads(cache.read_text(encoding="utf-8")) == {"10": 100, "20": 200, "99": 990}
                assert not await bilibili_gateway.fetch_room_info_and_update(10, update_uid=False)
                snapshot = runtime_state.SessionEndSnapshot(10, 1, monitoring_jobs._now())
                await monitoring_jobs.capture_end_snapshot(snapshot)
                assert snapshot.attention is None
                authenticated.set()
                await refresh_finished.wait()
                assert other_requests == [10, 20]
                assert saved == [(10, 1000), (20, 2000)]
                tasks.cancel_scope.cancel()
    anyio.run(scenario)


def test_first_uid_lookup_creates_cache_and_next_startup_reuses_it(monkeypatch, tmp_path):
    cache = tmp_path / "rooms.uids.json"
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
    monkeypatch.setattr(runtime_state, "STARTUP_ATTENTION_READY", asyncio.Event())
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {})
    monkeypatch.setattr(monitoring_jobs.room_config, "get_room_ids", lambda: [10])
    fetch = AsyncMock(side_effect=[{"uid": -1}, {"uid": "100"}])
    monkeypatch.setattr(bilibili_gateway, "_fetch_room_info", fetch)

    async def scenario():
        await monitoring_jobs.init_uids_and_attention_once(max_rounds=1)
        assert not cache.exists()
        await monitoring_jobs.init_uid_and_attention_for_room(10)
        assert json.loads(cache.read_text(encoding="utf-8")) == {"10": 100}
        runtime_state.ROOM_UIDS.clear()
        monitoring_jobs.load_cached_room_uids()
        await monitoring_jobs.init_uids_and_attention_once()
        assert runtime_state.ROOM_UIDS == {10: 100}
        assert fetch.await_count == 2

    anyio.run(scenario)


def test_startup_timeout_releases_healthy_rooms_and_keeps_retrying(monkeypatch):
    async def scenario():
        ready = asyncio.Event()
        fail_first_attempt = asyncio.Event()
        retry_started = asyncio.Event()
        retry_authenticated = asyncio.Event()
        started = []
        requested = []
        start_snapshots = []
        daily_snapshots = []
        attention_queue = asyncio.Queue()
        daily_queue = asyncio.Queue()
        today = monitoring_jobs._now().date()
        for room_id in (10, 20, 30, 40):
            attention_queue.put_nowait((room_id, room_id, "start", today))
            daily_queue.put_nowait((room_id, today))

        class Client:
            def __init__(self, room_id, first_attempt):
                self.room_id = room_id
                self.first_attempt = first_attempt

            async def wait_connected(self):
                if self.room_id == 10 and self.first_attempt:
                    await fail_first_attempt.wait()
                    raise InitError("synthetic initialization failure")
                if self.room_id == 10:
                    retry_started.set()
                    await retry_authenticated.wait()

        async def start(room_id):
            runtime_state.ROOM_CLIENTS[room_id] = Client(room_id, room_id not in started)
            started.append(room_id)

        async def batch(rooms):
            return {str(room): {"room_id": room, "uid": room, "live_status": int(room in (10, 20)),
                                "live_time": 1500000000} for room in rooms}

        async def fetch(room_id):
            requested.append(room_id)
            return {10: {"attention": 17}, 20: {"attention": 123}, 30: {"attention": 0}, 40: {}}[room_id]

        async def stagger(_seconds):
            await anyio.lowlevel.checkpoint()

        async def refresh():
            for room_id in (10, 20):
                await bilibili_gateway.fetch_room_info_and_update(room_id, update_uid=False)
            await asyncio.Event().wait()

        monkeypatch.setattr(runtime_state, "ROOMS_AWAITING_FIRST_AUTH", set())
        monkeypatch.setattr(runtime_state, "STARTUP_ATTENTION_READY", ready)
        monkeypatch.setattr(runtime_state, "ROOM_UIDS", {rid: rid for rid in (10, 20, 30, 40)})
        monkeypatch.setattr(runtime_state, "CURRENT_SESSIONS", {rid: rid for rid in (10, 20, 30, 40)})
        monkeypatch.setattr(runtime_state, "LAST_STATUS", {10: 1, 20: 1})
        monkeypatch.setattr(runtime_state, "ROOM_CLIENTS", {})
        monkeypatch.setattr(runtime_state, "ATTENTION_QUEUE", attention_queue)
        monkeypatch.setattr(runtime_state, "DAILY_ATTENTION_QUEUE", daily_queue)
        monkeypatch.setattr(monitoring_jobs.room_config, "get_room_ids", lambda: [10, 20, 30, 40])
        monkeypatch.setattr(monitoring_jobs, "STARTUP_AUTH_WAIT_SECONDS", 0.05)
        monkeypatch.setattr(monitoring_jobs, "start_client", start)
        monkeypatch.setattr(monitoring_jobs.asyncio, "sleep", stagger)
        monkeypatch.setattr(monitoring_jobs, "refresh_attention_scheduler", refresh)
        monkeypatch.setattr(bilibili_gateway, "fetch_status_batch", batch)
        monkeypatch.setattr(bilibili_gateway, "_fetch_room_info", fetch)
        monkeypatch.setattr(bilibili_gateway.RoomInfo, "upsert", lambda *_args, **_kwargs: None)
        monkeypatch.setattr(monitoring_jobs.LiveSession, "update_start_attention", lambda *args: start_snapshots.append(args))
        monkeypatch.setattr(monitoring_jobs.Attention, "upsert_daily", lambda *args: daily_snapshots.append(args))

        with anyio.fail_after(2):
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(bootstrap._run_clients_and_attention, ready)
                await anyio.lowlevel.checkpoint()
                assert not ready.is_set()
                assert requested == []

                await attention_queue.join()
                await daily_queue.join()
                assert started == [10, 20, 30, 40]
                assert start_snapshots == [(20, 123), (30, 0)]
                assert daily_snapshots == [(20, today, 123), (30, today, 0)]
                assert 10 not in requested

                fail_first_attempt.set()
                await retry_started.wait()
                assert started == [10, 20, 30, 40, 10]
                assert await bilibili_gateway.fetch_room_attention(10) is None
                retry_authenticated.set()
                await anyio.lowlevel.checkpoint()
                assert await bilibili_gateway.fetch_room_attention(10) == 17
                tasks.cancel_scope.cancel()

    anyio.run(scenario)


def test_invalid_room_identity_and_ambiguous_start_do_not_affect_siblings(monkeypatch):
    from app.live_startup import StartupRooms

    startup = StartupRooms()
    requested = []
    results = {
        1: {"uid": 10, "room_id": 1, "live_status": 1},
        2: {"uid": 999, "room_id": 2, "live_status": 0},
        3: {"uid": 30, "room_id": 999, "short_id": 3, "live_status": 1, "live_time": 1500000000},
        4: {"uid": 40, "room_id": 444, "live_status": 0},
    }

    async def fetch(rooms):
        requested.extend(rooms)
        return {str(row["room_id"]): row for row in results.values()}

    async def tick(seconds):
        if len(requested) == 4:
            raise asyncio.CancelledError

    monkeypatch.setattr(monitoring_jobs.LiveSession, "open_room_ids", lambda rooms: {2})
    monkeypatch.setattr(monitoring_jobs.room_config, "get_room_ids", lambda: list(results))
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {room: room * 10 for room in results})
    monkeypatch.setattr(bilibili_gateway, "fetch_status_batch", fetch)
    monkeypatch.setattr(asyncio, "sleep", tick)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(monitoring_jobs.monitor_all_rooms_status(startup))
    assert requested == [1, 2, 3, 4]
    assert runtime_state.LAST_STATUS == {3: 1}
    assert runtime_state.SESSION_ATTRIBUTION_PAUSED == {1, 2}
    assert runtime_state.RECOVERING_ROOMS == {2}
    assert runtime_state.event_session(3) == 3


@pytest.mark.parametrize("detail", [False, True])
def test_later_batch_start_waits_for_confirmation_before_splitting_a_session(monkeypatch, detail):
    room = 123
    start = datetime.datetime.fromtimestamp(1500000000)
    later = start + datetime.timedelta(hours=1)
    monkeypatch.setattr(monitoring_jobs.room_config, "get_room_ids", lambda: [room])
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {room: 42})
    runtime_state.LAST_STATUS[room] = 1
    runtime_state.STREAM_STARTS[room] = start
    runtime_state.LIVE_INFO[room] = {"live_time": start.strftime("%Y-%m-%d %H:%M:%S")}
    new_info = {"room_id": room, "uid": 42, "live_status": 1, "live_time": int(later.timestamp())}
    applied, candidates = [], {}
    monkeypatch.setattr(monitoring_jobs, "_now", lambda: later)
    monkeypatch.setattr(monitoring_jobs, "_apply_room_status", lambda r, info, now: applied.append(info) or True)
    monitoring_jobs._observe_room_status(room, new_info, None, candidates, detail=detail)
    if not detail:
        assert not applied
        assert room in runtime_state.SESSION_ATTRIBUTION_PAUSED
        monitoring_jobs._observe_room_status(room, new_info, None, candidates, detail=False)
    assert applied == [new_info]
    assert not candidates


@pytest.mark.parametrize("failure", ["timeout", "http", "invalid_data", "api_error"])
def test_startup_connects_during_status_outage_and_recovers_without_reconnecting(monkeypatch, failure):
    async def scenario():
        allow_retry = asyncio.Event()
        recovered = asyncio.Event()
        started, authenticated = [], []

        polled = []

        @asynccontextmanager
        async def get(url, **kwargs):
            if url == bilibili_gateway.LIVE_STATUS_API:
                assert kwargs["params"] == [("uids[]", "2"), ("uids[]", "1")]
                await asyncio.Event().wait()  # Keep the fallback in flight through primary recovery.
            assert url == bilibili_gateway.ROOM_BASE_INFO_API
            expected_order = ("10", "20") if allow_retry.is_set() else ("20", "10")
            assert kwargs["params"] == [("req_biz", "web_room_componet"), *(("room_ids", r) for r in expected_order)]
            polled.append(url)
            if allow_retry.is_set():
                rows = {str(room): {"uid": room // 10, "room_id": room, "live_status": int(room == 10),
                                    "live_time": 1500000000} for room in (20, 10)}
                payload = {"data": {"by_room_ids": rows}}
                status = 200
            elif failure == "timeout":
                raise TimeoutError
            else:
                status = 503 if failure == "http" else 200
                payload = {"code": -1, "data": {}} if failure == "api_error" else {"data": []}
            yield SimpleNamespace(status=status, json=AsyncMock(return_value=payload))

        async def start(room):
            started.append(room)
            async def wait_connected():
                authenticated.append(room)
            runtime_state.ROOM_CLIENTS[room] = SimpleNamespace(room_id=room, wait_connected=wait_connected,
                health_snapshot=lambda: {"authenticated": True, "connected_at": 1})

        async def tick(seconds):
            if round(seconds) == 15 and polled:
                if allow_retry.is_set():
                    recovered.set()
                    await asyncio.Event().wait()
                await allow_retry.wait()
            else:
                await anyio.lowlevel.checkpoint()

        monkeypatch.setattr(monitoring_jobs.room_config, "get_room_ids", lambda: [20, 10])
        monkeypatch.setattr(monitoring_jobs.LiveSession, "open_room_ids", lambda rooms: {20})
        monkeypatch.setattr(runtime_state, "RECOVERING_ROOMS", set())
        monkeypatch.setattr(runtime_state, "SESSION_ATTRIBUTION_PAUSED", set())
        monkeypatch.setattr(runtime_state, "ROOM_UIDS", {10: 1, 20: 2})
        monkeypatch.setattr(runtime_state, "ROOM_CLIENTS", {})
        monkeypatch.setattr(runtime_state, "aiohttp_session", SimpleNamespace(get=get))
        monkeypatch.setattr(monitoring_jobs, "start_client", start)
        monkeypatch.setattr(monitoring_jobs.asyncio, "sleep", tick)
        # Normal main.py startup seeds 0 for every configured room.
        for room in (10, 20):
            room_lifecycle.ensure_room_state(room)
        monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {})
        handler = event_ingestion.MyHandler()
        flushes = []
        monkeypatch.setattr(monitoring_jobs, "flush_pending_danmaku_for_room", lambda *args: flushes.append(args))

        def send(room, timestamp, uid, *, mirror=False):
            handler._on_danmaku(SimpleNamespace(room_id=room), SimpleNamespace(
                timestamp=timestamp, uid=uid, privilege_type=3, dm_type=1, is_mirror=mirror,
            ))

        with anyio.fail_after(2):
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(monitoring_jobs.run_clients_loop)
                await runtime_state.STARTUP_ATTENTION_READY.wait()
                assert started == authenticated == [20, 10]
                assert runtime_state.LAST_STATUS == {10: 0, 20: 0}
                assert runtime_state.CURRENT_SESSIONS == {}
                assert 20 in runtime_state.SESSION_ATTRIBUTION_PAUSED
                send(10, 1500000000, 99)  # Same event time as LIVE, but received before it.
                assert not runtime_state.WS_EVENT_BUFFERS
                handler.handle(runtime_state.ROOM_CLIENTS[10], {"cmd": "LIVE", "roomid": 10, "live_time": 1500000000})
                send(10, 1499999999, 100)  # before confirmed start
                send(10, 1500000000, 101)
                send(10, 1500000060, 102, mirror=True)
                send(20, 1500000060, 103)  # will be confirmed offline
                assert not runtime_state.DANMAKU_PENDING
                allow_retry.set()
                await recovered.wait()
                assert runtime_state.LAST_STATUS == {10: 1, 20: 0}
                assert runtime_state.CURRENT_SESSIONS == {10: 10}
                send(10, 1500000910, 104)
                send(20, 1500000910, 105)
                info = {"room_id": 10, "uid": 1, "live_status": 1, "live_time": 1500000000}
                monitoring_jobs._observe_room_status(10, info, None, {}, detail=False)
                assert not runtime_state.WS_EVENT_BUFFERS
                assert flushes == [(10, 10)]
                assert 20 not in runtime_state.DANMAKU_PENDING
                pending = runtime_state.DANMAKU_PENDING[10]
                assert pending.monthly["201707"].total == pending.sessions[10].total == 2
                assert pending.sessions[10].captain == pending.sessions[10].emoticon == 2
                assert pending.senders[10].counts == {101: 1, 104: 1}
                assert {k.bucket_index: v.total for k, v in pending.buckets.items()} == {0: 1, 1: 1}
                assert started == [20, 10]
                tasks.cancel_scope.cancel()

    asyncio.run(scenario())


def test_short_broadcast_between_polls_and_late_status_response(monkeypatch):
    from app.live_status_polling import LiveStatusPoller

    room = 10
    ts = 1500000000
    client = SimpleNamespace(tmp_room_id=room, room_id=22110, is_authenticated=True,
                             health_snapshot=lambda: {"authenticated": True, "connected_at": 1})
    handler = event_ingestion.MyHandler()
    pending = {}
    monkeypatch.setattr(monitoring_jobs.room_config, "get_room_ids", lambda: [room])
    monkeypatch.setattr(runtime_state, "ROOM_CLIENTS", {room: client})
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {room: 123})
    monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {})
    seen = []
    def observe(r, info, detail):
        seen.append(info["live_status"])
        monitoring_jobs._observe_room_status(r, info, None, pending, detail=detail)

    async def send(cmd, **fields):
        await handler.handle_async(client, {"cmd": cmd, "roomid": str(client.room_id), **fields})

    async def exchange(ids):
        await send("LIVE", live_time=ts)
        window = runtime_state.WS_EVENT_BUFFERS[room]
        await send("LIVE", live_time=ts)
        handler._on_danmaku(client, SimpleNamespace(timestamp=ts, uid=123))
        await send("PREPARING", send_time=(ts + 2) * 1000)
        handler._on_danmaku(client, SimpleNamespace(timestamp=ts + 2, uid=234))
        assert len(window.events) == 1 and window.current is None
        # This request began before the WS transitions. Its delayed answer
        # must not resurrect the completed segment or consume the evidence.
        return {str(client.room_id): {"room_id": client.room_id, "short_id": room, "uid": 123,
                                      "live_status": 1, "live_time": ts}}

    monkeypatch.setattr(bilibili_gateway, "fetch_status_batch", exchange)
    asyncio.run(LiveStatusPoller(observe)._check_base([room]))
    assert not seen and not runtime_state.CURRENT_SESSIONS
    monitoring_jobs._observe_room_status(room, None, None, pending, detail=False)
    assert room in runtime_state.WS_EVENT_BUFFERS
    observe(room, {"room_id": room, "uid": 123, "live_status": 0}, False)
    assert not runtime_state.WS_EVENT_BUFFERS and not runtime_state.DANMAKU_PENDING
    assert not runtime_state.CURRENT_SESSIONS
    writes = []
    monkeypatch.setattr(event_ingestion, "persist_payment", writes.append)
    asyncio.run(send("LIVE", live_time=ts + 3))
    when = datetime.datetime.fromtimestamp(ts + 3, runtime_state.SHANGHAI).replace(tzinfo=None)
    handler._record_payment(client, when, 1, "gift", 1000)
    observe(room, {"room_id": room, "uid": 123, "live_status": 1, "live_time": ts + 3}, False)
    original, attachment = writes
    assert original.room_id == attachment.room_id == client.room_id
    assert original.token == attachment.token and attachment.target.room_id == room


def test_opening_requires_current_authenticated_room_and_https(monkeypatch):
    room, ts = 71, 1500000000
    health = {"authenticated": False, "connected_at": 1}
    client = SimpleNamespace(room_id=room, health_snapshot=lambda: health)
    handler = event_ingestion.MyHandler()
    monkeypatch.setattr(runtime_state, "ROOM_CLIENTS", {room: client})
    monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {})
    monkeypatch.setattr(monitoring_jobs, "flush_pending_danmaku_for_room", lambda *args: None)
    command = {"cmd": "LIVE", "roomid": room, "live_time": ts}
    handler.handle(client, command)
    health["authenticated"] = True
    handler.handle(SimpleNamespace(room_id=room), command)
    handler.handle(client, {**command, "roomid": 999})
    handler.handle(client, {"cmd": "STOP_LIVE_ROOM_LIST", "data": {"room_id_list": [room]}})
    assert not runtime_state.WS_EVENT_BUFFERS
    handler.handle(client, command)
    handler._on_danmaku(client, SimpleNamespace(timestamp=ts + 1, uid=1))
    assert not runtime_state.CURRENT_SESSIONS
    assert monitoring_jobs._apply_room_status(room, {"live_status": 2}, monitoring_jobs._now())
    assert not runtime_state.WS_EVENT_BUFFERS and not runtime_state.DANMAKU_PENDING
    handler.handle(client, command)
    for delta in (0, 2):
        handler._on_danmaku(client, SimpleNamespace(timestamp=ts + delta, uid=delta + 1))
    # The API is authoritative even when the WS start differs by a second.
    assert monitoring_jobs._apply_room_status(room, {"live_status": 1, "live_time": ts + 1}, monitoring_jobs._now())
    assert runtime_state.DANMAKU_PENDING[room].senders[room].counts == {3: 1}
    assert not runtime_state.WS_EVENT_BUFFERS


def test_ws_event_buffer_expires_idle_rooms_and_bounds_each_room(monkeypatch, caplog):
    from app import DanmakuCounts, ws_event_buffer

    now = [0.0]
    monkeypatch.setattr(ws_event_buffer, "monotonic", lambda: now[0])
    limit = ws_event_buffer.ROOM_LIMIT

    async def scenario():
        buffer = ws_event_buffer.RoomEventBuffer()
        start = datetime.datetime(2026, 12, 1)
        for uid in range(1, limit + 2):
            buffer.add(10, start, DanmakuCounts(total=1), uid)
        assert len(buffer.events) == limit and buffer.events[0][3] == 2
        now[0] = ws_event_buffer.WINDOW_SECONDS - 1
        buffer.add(10, start, DanmakuCounts(total=1), limit + 2)
        now[0] = ws_event_buffer.WINDOW_SECONDS
        buffer.timer.cancel()
        buffer._expire()
        assert [e[3] for e in buffer.events] == [limit + 2]
        now[0] = 2 * ws_event_buffer.WINDOW_SECONDS - 1
        buffer.finish()
        assert not buffer.events and buffer.timer is None

    asyncio.run(scenario())
    assert caplog.text.count(f"room_id=10 limit={limit}") == 1


@pytest.mark.skipif(not hasattr(time, "tzset"), reason="requires changing the process timezone")
def test_ws_replay_uses_shanghai_time_under_utc_host(monkeypatch):
    from app.live_startup import reported_start

    room = 10
    start = datetime.datetime(2026, 11, 15, 21, 11, 9)
    ts = 1794748269
    runtime_state.CURRENT_SESSIONS[room] = room
    runtime_state.await_live_segment(room)
    metrics_runtime.start_session(room, room, start)
    replayed = []
    monkeypatch.setattr(event_ingestion, "persist_payment", replayed.append)
    handler = event_ingestion.MyHandler()
    client = SimpleNamespace(room_id=room)

    try:
        with monkeypatch.context() as utc:
            utc.setenv("TZ", "UTC")
            time.tzset()
            before = datetime.datetime.now(runtime_state.SHANGHAI).replace(tzinfo=None)
            assert before <= monitoring_jobs._now() <= datetime.datetime.now(runtime_state.SHANGHAI).replace(tzinfo=None)
            now = start + datetime.timedelta(seconds=45)
            assert reported_start({"live_time": ts}, now) == start
            assert reported_start({"live_time": str(start)}, now) == start
            for uid, timestamp_ms in ((1, ts * 1000), (2, (ts + 47) * 1000 + 1)):
                handler._on_gift(client, SimpleNamespace(
                    gift_name="gift", uid=uid, uname="viewer", num=1, timestamp=timestamp_ms,
                    coin_type="gold", total_price=1000, total_coin=1000, is_blind_box=False,
                ))
            event_ingestion.release_ws_buffer(room, start, now)
    finally:
        time.tzset()

    original, future, attachment = replayed
    assert original.target is None and future.target is None
    assert attachment.token == original.token
    assert (attachment.event_time, attachment.coins, attachment.uid) == (start, 1000, 1)
    assert attachment.target.bucket_index == 0
