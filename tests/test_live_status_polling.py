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
    ids = list(range(1, count + 1))
    rooms = ids if by_room else [*ids, 1001]  # A second configured room ID belongs to UID 1.
    monkeypatch.setattr(room_config, "get_room_ids", lambda: rooms)
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {**{i: i for i in ids}, 1001: 1})
    batches = []
    interval = 15 if by_room or count > 100 else 30

    async def scenario():
        loop = asyncio.get_running_loop()
        now = 0.0
        async def fetch(ids, **kwargs):
            nonlocal now
            assert kwargs.get("by_room", True) is by_room
            batches.append(ids)
            now += 4  # Simulate four seconds spent awaiting this response.
            return {str(i): {"room_id": i} for i in ids}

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
        if not by_room:
            poller.uid_fallback.add(rooms)
        with pytest.raises(asyncio.CancelledError):
            await (poller.poll_primary() if by_room else poller.poll_uids())

    asyncio.run(scenario())
    assert batches == [ids[i:i + 100] for i in range(0, count, 100)] * 2


def test_double_412_escalates_and_recovery_discards_inflight_lower_tiers(monkeypatch):
    async def scenario():
        rooms = [3, 10]
        monkeypatch.setattr(room_config, "get_room_ids", lambda: rooms)
        monkeypatch.setattr(runtime_state, "ROOM_UIDS", {3: 33, 10: 11})
        requested, observed = [], []
        sleeps = defaultdict(asyncio.Queue)
        yield_to_workers = asyncio.sleep
        slow_detail, slow_uid = asyncio.Event(), asyncio.Event()
        release_detail, release_uid = asyncio.Event(), asyncio.Event()
        def row(room, title):
            return {"room_id": 23058 if room == 3 else room, "short_id": 3 if room == 3 else 0,
                    "uid": runtime_state.ROOM_UIDS[room], "live_status": 0, "title": title}

        @asynccontextmanager
        async def get(url, **kwargs):
            requested.append(url)
            status = 200
            if url == gateway.ROOM_BASE_INFO_API:
                assert kwargs["params"] == [("req_biz", "web_room_componet"), ("room_ids", "3"), ("room_ids", "10")]
                if requested.count(url) == 1:
                    status, body = 412, None
                else:
                    body = {"code": 0, "data": {"by_room_ids": {"23058": row(3, "primary"), "10": row(10, "primary")}}}
            elif url == gateway.LIVE_STATUS_API:
                assert kwargs["params"] == [("uids[]", "33"), ("uids[]", "11")]
                if requested.count(url) == 1:
                    body = {"code": -412, "data": None}
                else:
                    if requested.count(url) == 3:
                        slow_uid.set()
                        await release_uid.wait()
                    body = {"code": 0, "data": {str(runtime_state.ROOM_UIDS[r]): row(r, "uid") for r in rooms}}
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
                assert requested == [gateway.ROOM_BASE_INFO_API, gateway.LIVE_STATUS_API,
                                     gateway.ROOM_INFO_API + "?room_id=3"]
                (await sleeps[30].get()).set()
                next_uid = await sleeps[30].get()
                assert observed == [(3, "uid"), (10, "uid")]
                release_detail.set()
                (await sleeps[1].get()).set()
                next_uid.set()
                await slow_uid.wait()
                (await sleeps[15].get()).set()
                await sleeps[15].get()
                release_uid.set()
                (await sleeps[30].get()).set()
                await yield_to_workers(0)
                assert observed == [(3, "uid"), (10, "uid"), (3, "primary"), (10, "primary")]
                assert len(requested) == 6
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    asyncio.run(scenario())


@pytest.mark.parametrize("by_room", [True, False])
@pytest.mark.parametrize(("status", "payload"), [
    (412, None), (200, {"code": -412}), (200, {"code": 412}),
    (403, None), (503, None), (200, {"code": -352}), (200, {"data": []}),
    (200, {"data": {}}), (200, ValueError()), (None, TimeoutError()),
    (200, {"data": {"by_room_ids": {"8": {"room_id": 8}}, "80": {"uid": 80}}}),
])
def test_unavailable_batch_enables_next_tier(monkeypatch, status, payload, by_room):
    @asynccontextmanager
    async def get(url, **kwargs):
        assert url == (gateway.ROOM_BASE_INFO_API if by_room else gateway.LIVE_STATUS_API)
        if status is None:
            raise payload
        parse = AsyncMock(side_effect=payload) if isinstance(payload, Exception) else AsyncMock(return_value=payload)
        yield SimpleNamespace(status=status, json=parse)

    rooms = [8, 9]
    monkeypatch.setattr(room_config, "get_room_ids", lambda: rooms)
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {8: 80, 9: 90})
    monkeypatch.setattr(runtime_state, "aiohttp_session", SimpleNamespace(get=get))
    observed = []
    poller = LiveStatusPoller(lambda room, info, detail: observed.append((room, info)))
    if by_room:
        asyncio.run(poller._check_base(rooms))
        assert list(poller.uid_fallback.active) == rooms
        assert not poller.detail.active
    else:
        poller.uid_fallback.add(rooms)
        monkeypatch.setattr(asyncio, "sleep", AsyncMock(side_effect=asyncio.CancelledError))
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(poller.poll_uids())
        assert list(poller.detail.active) == rooms
    assert not observed


@pytest.mark.parametrize("by_room", [True, False])
def test_partial_batch_keeps_available_room_without_further_fallback(monkeypatch, by_room):
    rooms = [8, 9]
    row = {"uid": 80, "room_id": 8, "live_status": 1}
    data = {"by_room_ids": {"8": row}} if by_room else {"80": row}
    response = SimpleNamespace(status=200, json=AsyncMock(return_value={"code": 0, "data": data}))

    @asynccontextmanager
    async def get(url, **kwargs):
        yield response

    monkeypatch.setattr(room_config, "get_room_ids", lambda: rooms)
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {8: 80, 9: 90})
    monkeypatch.setattr(runtime_state, "aiohttp_session", SimpleNamespace(get=get))
    observed = []
    poller = LiveStatusPoller(lambda room, info, detail: observed.append((room, info)))
    if by_room:
        asyncio.run(poller._check_base(rooms))
        assert not poller.uid_fallback.active
    else:
        poller.uid_fallback.add(rooms)
        monkeypatch.setattr(asyncio, "sleep", AsyncMock(side_effect=asyncio.CancelledError))
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(poller.poll_uids())
    assert observed == [(8, row), (9, None)]
    assert not poller.detail.active


@pytest.mark.parametrize("by_room", [True, False])
def test_partial_recovery_releases_only_rooms_with_matching_valid_status(monkeypatch, by_room):
    rooms = [8, 9, 10, 11, 12]
    monkeypatch.setattr(room_config, "get_room_ids", lambda: rooms)
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {r: 10 * r for r in rooms})
    rows = {
        ("1008" if by_room else "80"): {"room_id": 1008, "short_id": 8, "uid": 80, "live_status": 0},
        ("10" if by_room else "100"): {"room_id": 10, "uid": 999, "live_status": 1},
        ("11" if by_room else "110"): {"room_id": 11, "uid": 110, "live_status": -1},
    }
    monkeypatch.setattr(gateway, "fetch_status_batch", AsyncMock(return_value=rows))
    poller = LiveStatusPoller(lambda *args: None)
    # Room 12 has never needed the detail tier. Missing it must not add new work.
    poller.uid_fallback.add(rooms[:-1] if by_room else rooms)
    poller.detail.add(rooms[:-1])
    uid_tokens, detail_tokens = dict(poller.uid_fallback.active), dict(poller.detail.active)
    if by_room:
        asyncio.run(poller._check_base(rooms))
        del uid_tokens[8]
    else:
        monkeypatch.setattr(asyncio, "sleep", AsyncMock(side_effect=asyncio.CancelledError))
        with pytest.raises(asyncio.CancelledError):
            asyncio.run(poller.poll_uids())
    del detail_tokens[8]
    assert poller.uid_fallback.active == uid_tokens
    assert poller.detail.active == detail_tokens


def test_primary_failure_only_enrolls_affected_batch_and_keeps_its_progress(monkeypatch):
    rooms = list(range(1, 102))
    monkeypatch.setattr(room_config, "get_room_ids", lambda: rooms)
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {room: room for room in rooms})
    calls, observed = [], []
    poller = LiveStatusPoller(lambda room, info, detail: observed.append(room))
    original = {}

    async def fetch(ids):
        calls.append(ids)
        return None if ids[0] == 1 else {"101": {"room_id": 101, "uid": 101}}

    async def wait(seconds):
        assert round(seconds) == 15
        if len(calls) == 1:
            original.update(poller.uid_fallback.active)
        if len(calls) == 3:
            raise asyncio.CancelledError

    monkeypatch.setattr(gateway, "fetch_status_batch", fetch)
    monkeypatch.setattr(asyncio, "sleep", wait)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(poller.poll_primary())
    assert list(original) == rooms[:100]
    assert original == poller.uid_fallback.active
    assert observed == [101]
    assert not poller.detail.active


def test_missing_uid_uses_detail_until_uid_batch_can_cover_the_room(monkeypatch):
    rooms = [8, 9]
    monkeypatch.setattr(room_config, "get_room_ids", lambda: rooms)
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {8: 80})
    requested, observed = [], []
    poller = LiveStatusPoller(lambda room, info, detail: observed.append(room))
    poller.uid_fallback.add(rooms)

    async def fetch(uids, *, by_room):
        assert not by_room
        requested.append(uids)
        return {str(uid): {"room_id": uid // 10, "uid": uid, "live_status": 0} for uid in uids}

    async def wait(seconds):
        assert seconds == 30
        if len(requested) == 1:
            assert list(poller.detail.active) == [9]
            runtime_state.ROOM_UIDS[9] = 90
        else:
            raise asyncio.CancelledError

    monkeypatch.setattr(gateway, "fetch_status_batch", fetch)
    monkeypatch.setattr(asyncio, "sleep", wait)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(poller.poll_uids())
    assert requested == [[80], [80, 90]]
    assert observed == [8, 8, 9]
    assert not poller.detail.active


def test_cold_cache_can_poll_primary_before_websocket_supplies_uid(monkeypatch, tmp_path):
    async def scenario():
        called, observed = [], []
        primary_done = asyncio.Event()
        release_lookup, cached = asyncio.Event(), asyncio.Event()
        @asynccontextmanager
        async def get(url, **kwargs):
            called.append(url)
            if url == gateway.ROOM_INIT_API + "?id=3":
                await release_lookup.wait()
                data = {"room_id": 23058, "short_id": 3, "uid": 33, "live_status": 0}
            else:
                assert url == gateway.ROOM_BASE_INFO_API
                data = {"by_room_ids": {"23058": {"room_id": 23058, "short_id": 3, "uid": 33, "live_status": 1}}}
            yield SimpleNamespace(status=200, json=AsyncMock(return_value={"code": 0, "data": data}))

        def observe(room, info, detail):
            observed.append((room, info["live_status"]))
            primary_done.set()

        async def wait(seconds):
            if seconds == 1 and runtime_state.ROOM_UIDS:
                cached.set()
            await asyncio.Event().wait()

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
                assert not runtime_state.ROOM_UIDS
                release_lookup.set()
                await cached.wait()
            assert called == [gateway.ROOM_BASE_INFO_API, gateway.ROOM_INIT_API + "?id=3"]
            assert observed == [(3, 1)]
            assert runtime_state.ROOM_UIDS == {3: 33}
        finally:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    asyncio.run(scenario())
