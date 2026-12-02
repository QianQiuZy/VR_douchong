import asyncio
from collections import defaultdict
from contextlib import asynccontextmanager, suppress
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app import bilibili_gateway as gateway
from app import room_config, runtime_state
from app.live_status_polling import LiveStatusPoller


@pytest.mark.parametrize("count", [1, 100, 101, 201])
@pytest.mark.parametrize("by_room", [False, True])
def test_batch_intervals_and_round_boundaries(monkeypatch, count, by_room):
    rooms = list(range(1, count + 1))
    monkeypatch.setattr(room_config, "get_room_ids", lambda: rooms)
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {r: r for r in rooms})
    batches = []
    interval = 15 if by_room or count > 100 else 30

    async def scenario():
        loop = asyncio.get_running_loop()
        now = 0.0
        async def fetch(ids, **kwargs):
            nonlocal now
            assert kwargs.get("by_room", False) is by_room
            batches.append(ids)
            now += 4  # Simulate four seconds spent awaiting this response.
            return False, {}

        async def wait(seconds):
            nonlocal now
            assert seconds == (interval - 4 if by_room else interval)
            now += seconds
            if len(batches) == 2 * ((count + 99) // 100):
                raise asyncio.CancelledError

        monkeypatch.setattr(loop, "time", lambda: now)
        monkeypatch.setattr(asyncio, "sleep", wait)
        monkeypatch.setattr(gateway, "fetch_status_batch", fetch)
        poller = LiveStatusPoller(lambda *args: None)
        if by_room:
            poller.base.add(rooms)
        with pytest.raises(asyncio.CancelledError):
            await (poller.poll_base() if by_room else poller.poll_primary())

    asyncio.run(scenario())
    assert batches == [rooms[i:i + 100] for i in range(0, count, 100)] * 2


def test_double_412_escalates_and_recovery_discards_inflight_lower_tiers(monkeypatch):
    async def scenario():
        rooms = [3, 10]
        monkeypatch.setattr(room_config, "get_room_ids", lambda: rooms)
        monkeypatch.setattr(runtime_state, "ROOM_UIDS", {3: 33, 10: 11})
        requested, observed = [], []
        sleeps = defaultdict(asyncio.Queue)
        yield_to_workers = asyncio.sleep
        slow_detail, slow_base = asyncio.Event(), asyncio.Event()
        release_detail, release_base = asyncio.Event(), asyncio.Event()
        def row(room, title):
            return {"room_id": 23058 if room == 3 else room, "short_id": 3 if room == 3 else 0,
                    "uid": runtime_state.ROOM_UIDS[room], "live_status": 0, "title": title}

        @asynccontextmanager
        async def get(url, **kwargs):
            requested.append(url)
            status = 200
            if url == gateway.LIVE_STATUS_API:
                assert kwargs["params"] == [("uids[]", "33"), ("uids[]", "11")]
                if requested.count(url) == 1:
                    status, body = 412, None
                else:
                    body = {"code": 0, "data": {str(runtime_state.ROOM_UIDS[r]): row(r, "primary") for r in rooms}}
            elif url == gateway.ROOM_BASE_INFO_API:
                assert kwargs["params"] == [("req_biz", "web_room_componet"), ("room_ids", "3"), ("room_ids", "10")]
                if requested.count(url) == 1:
                    body = {"code": -412, "data": None}
                else:
                    if requested.count(url) == 3:
                        slow_base.set()
                        await release_base.wait()
                    body = {"code": 0, "data": {"by_room_ids": {"23058": row(3, "base"), "10": row(10, "base")}}}
            else:
                assert url == gateway.ROOM_INFO_API + "?room_id=3"
                slow_detail.set()
                await release_detail.wait()
                body = {"code": 0, "data": row(3, "detail")}
            yield SimpleNamespace(status=status, json=AsyncMock(return_value=body))

        async def wait(seconds):
            gate = asyncio.Event()
            sleeps[round(seconds)].put_nowait(gate)
            await gate.wait()

        monkeypatch.setattr(runtime_state, "aiohttp_session", SimpleNamespace(get=get))
        monkeypatch.setattr(asyncio, "sleep", wait)
        poller = LiveStatusPoller(lambda room, info, detail: observed.append((room, info["title"])))
        task = asyncio.create_task(poller.run())
        try:
            async with asyncio.timeout(2):
                await slow_detail.wait()
                assert requested == [gateway.LIVE_STATUS_API, gateway.ROOM_BASE_INFO_API,
                                     gateway.ROOM_INFO_API + "?room_id=3"]
                (await sleeps[15].get()).set()
                next_base = await sleeps[15].get()
                assert observed == [(3, "base"), (10, "base")]
                release_detail.set()
                (await sleeps[1].get()).set()
                next_base.set()
                await slow_base.wait()
                (await sleeps[30].get()).set()
                await sleeps[30].get()
                release_base.set()
                (await sleeps[15].get()).set()
                await yield_to_workers(0)
                assert observed == [(3, "base"), (10, "base"), (3, "primary"), (10, "primary")]
                assert len(requested) == 6
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    asyncio.run(scenario())


@pytest.mark.parametrize(("status", "payload", "blocked"), [
    (412, None, True), (200, {"code": -412}, True), (200, {"code": 412}, True),
    (403, None, False), (503, None, False), (200, {"code": -352}, False), (200, {"data": []}, False),
])
def test_only_explicit_412_enables_room_detail(monkeypatch, status, payload, blocked):
    @asynccontextmanager
    async def get(url, **kwargs):
        assert url == gateway.ROOM_BASE_INFO_API
        yield SimpleNamespace(status=status, json=AsyncMock(return_value=payload))

    monkeypatch.setattr(runtime_state, "aiohttp_session", SimpleNamespace(get=get))
    observed = []
    poller = LiveStatusPoller(lambda room, info, detail: observed.append((room, info)))
    poller.base.add([8, 9])
    asyncio.run(poller._check_base(dict(poller.base.active)))
    assert list(poller.detail.active) == ([8, 9] if blocked else [])
    assert observed == ([] if blocked else [(8, None), (9, None)])


def test_primary_412_only_enrolls_affected_batch_and_keeps_its_progress(monkeypatch):
    rooms = list(range(1, 102))
    monkeypatch.setattr(room_config, "get_room_ids", lambda: rooms)
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {room: room for room in rooms})
    calls, observed = [], []
    poller = LiveStatusPoller(lambda room, info, detail: observed.append(room))
    original = {}

    async def fetch(ids):
        calls.append(ids)
        return (True, None) if ids[0] == 1 else (False, {"101": {"uid": 101}})

    async def wait(seconds):
        assert seconds == 15
        if len(calls) == 1:
            original.update(poller.base.active)
        if len(calls) == 3:
            raise asyncio.CancelledError

    monkeypatch.setattr(gateway, "fetch_status_batch", fetch)
    monkeypatch.setattr(asyncio, "sleep", wait)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(poller.poll_primary())
    assert list(original) == rooms[:100]
    assert original == poller.base.active
    assert observed == [101]
    assert not poller.detail.active


def test_cold_cache_can_poll_primary_before_websocket_supplies_uid(monkeypatch, tmp_path):
    async def scenario():
        called, observed = [], []
        primary_done = asyncio.Event()
        @asynccontextmanager
        async def get(url, **kwargs):
            called.append(url)
            if url == gateway.ROOM_INIT_API + "?id=3":
                data = {"room_id": 23058, "short_id": 3, "uid": 33, "live_status": 0}
            else:
                assert url == gateway.LIVE_STATUS_API
                data = {"33": {"room_id": 23058, "short_id": 3, "uid": 33, "live_status": 1}}
            yield SimpleNamespace(status=200, json=AsyncMock(return_value={"code": 0, "data": data}))

        def observe(room, info, detail):
            observed.append((room, info["live_status"]))
            primary_done.set()

        yield_to_workers = asyncio.sleep
        async def wait(seconds):
            if seconds == 30:
                await asyncio.Event().wait()
            await yield_to_workers(0)

        monkeypatch.setattr(asyncio, "sleep", wait)
        monkeypatch.setattr(room_config, "get_room_ids", lambda: [3])
        monkeypatch.setattr(runtime_state, "ROOM_UIDS", {})
        monkeypatch.setattr(runtime_state, "ROOM_CLIENTS", {})
        monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
        monkeypatch.setattr(runtime_state, "aiohttp_session", SimpleNamespace(get=get))
        task = asyncio.create_task(LiveStatusPoller(observe).run())
        try:
            async with asyncio.timeout(2):
                await primary_done.wait()
            assert called == [gateway.ROOM_INIT_API + "?id=3", gateway.LIVE_STATUS_API]
            assert observed == [(3, 1)]
            assert runtime_state.ROOM_UIDS == {3: 33}
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    asyncio.run(scenario())
