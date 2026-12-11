import asyncio
import datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app import bilibili_gateway, event_ingestion, metrics_runtime, monitoring_jobs, runtime_state


@pytest.fixture(autouse=True)
def isolated_event_state(monkeypatch):
    for name in ("CURRENT_SESSIONS", "LAST_STATUS", "DANMAKU_PENDING", "ROOM_UIDS"):
        monkeypatch.setattr(runtime_state, name, {})
    monkeypatch.setattr(runtime_state, "GUARD_FANS_QUEUE", asyncio.Queue())
    monkeypatch.setattr(metrics_runtime, "_buckets", {})


class _FailedResponse:
    status = 500

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        return False


class _FailedSession:
    def get(self, *args, **kwargs):
        return _FailedResponse()


def test_handler_records_gift_guard_sc_notice_and_danmaku(monkeypatch):
    calls = []
    client = SimpleNamespace(room_id=301)
    runtime_state.CURRENT_SESSIONS[301] = 44
    runtime_state.LAST_STATUS[301] = 1
    metrics_runtime.start_session(44, 301, datetime.datetime(2026, 4, 1))
    monkeypatch.setattr(event_ingestion, "persist_payment", calls.append)
    handler = event_ingestion.MyHandler()
    handler.__getattribute__("_on_gift")(client, SimpleNamespace(coin_type="gold", total_price=1000, total_coin=1000, gift_name="gift", num=1, uname="u", uid=1))
    handler.__getattribute__("_on_user_toast_v2")(client, SimpleNamespace(price=1000, num=1, guard_level=3, username="u", uid=1, unit="月", start_time=None))
    handler.__getattribute__("_on_super_chat")(client, SimpleNamespace(price=30, uname="u", uid=1, message="sc", time=1_700_000_000))
    handler.__getattribute__("_on_common_notice_danmaku")(client, SimpleNamespace(content_segments=[SimpleNamespace(text="u"), SimpleNamespace(text="干杯之旅")], content_text="u 干杯之旅"))
    handler.__getattribute__("_on_danmaku")(
        client,
        SimpleNamespace(is_mirror=False, privilege_type=0, timestamp=1_775_000_000),
    )
    pending = runtime_state.DANMAKU_PENDING[301].monthly["202604"]
    assert pending.total == 1
    assert pending.normal == 1
    assert [(event.category, event.coins) for event in calls] == [
        ("gift", 1000), ("guard", 1000), ("super_chat", 30000), ("gift", 10000),
    ]
    assert [event.target.session_id for event in calls] == [44] * 4
    assert calls[2].sc_log == ("u", "sc")
    assert calls[3].uid == 0


def test_captain_purchase_is_recorded_once_across_paired_commands(monkeypatch):
    room_id = 309
    client = SimpleNamespace(room_id=room_id)
    runtime_state.CURRENT_SESSIONS[room_id] = 44
    calls = []
    monkeypatch.setattr(event_ingestion, "persist_payment", calls.append)
    message = SimpleNamespace(
        price=1680,
        num=1,
        guard_level=3,
        username="edeN滸",
        uid=246954,
        start_time=1_756_526_059, unit="月", payflow_id="pf-1",
    )

    handler = event_ingestion.MyHandler()
    handler.__getattribute__("_on_buy_guard")(client, message)
    handler.__getattribute__("_on_user_toast_v2")(client, message)

    event, = calls
    assert (event.coins, event.uid, event.identities) == (1680, 246954, ("guard:pf-1",))
    runtime_state.CURRENT_SESSIONS.pop(room_id, None)


@pytest.mark.parametrize(
    "level,num,raw_price,unit,source,expected_coins",
    [
        (2, 12, 19576000, "月", 0, 19176000),  # Capture 20261115-201622-1820703922.log:24311
        (2, 12, 9588000, "月", 1, 9588000),
        (2, 12, 9588001, "月", 1, 19176000),
        (1, 6, 99999000, "月", 0, 99999000),
        (1, 12, 199999000, "月", 0, 199999000),
        (3, 1, 168000, "月", 1, 168000),
        (3, 1, 1900, "月", 0, 198000),
        (3, 3, 200000, "*3天", 0, 200000),
        (3, 1, 168000, "月", 2, 168000),
    ],
)
def test_toast_guard_records_same_package_value_at_every_scope(
    monkeypatch, level, num, raw_price, unit, source, expected_coins,
):
    room_id, session_id, uid = 1820703922, 44, 7
    timestamp = 1794748269
    when = datetime.datetime(2026, 11, 15, 21, 11, 9)
    runtime_state.CURRENT_SESSIONS[room_id] = session_id
    metrics_runtime.start_session(session_id, room_id, when)
    capture = Mock()
    monkeypatch.setattr(event_ingestion, "persist_payment", capture)
    payload = {
        "sender_uinfo": {"uid": uid, "base": {"name": "viewer"}},
        "guard_info": {"guard_level": level, "start_time": timestamp, "end_time": timestamp},
        "pay_info": {"price": raw_price, "num": num, "unit": unit, "payflow_id": "test-payflow"},
        "gift_info": {"gift_id": 1},
        "option": {"source": source},
        "toast_msg": "",
    }
    event_ingestion.MyHandler().handle(
        SimpleNamespace(room_id=room_id), {"cmd": "USER_TOAST_MSG_V2", "data": payload},
    )

    capture.assert_called_once()
    event = capture.call_args.args[0]
    assert (event.category, event.coins, event.room_id, event.event_time) == (
        "guard", expected_coins, room_id, when,
    )
    assert event.uid == uid
    assert event.whale_shares == (((uid, 1_900), (0, 196_100)) if raw_price == 1900 else ())
    assert event.identities == ("guard:test-payflow",)
    assert (event.target.session_id, event.target.month, event.target.bucket_index) == (session_id, "202611", 0)


def test_super_chat_buffers_attribution_until_live_status_confirms(monkeypatch):
    client = SimpleNamespace(room_id=305)
    start = datetime.datetime(2026, 8, 30, 12, 0)
    runtime_state.await_live_segment(305)
    calls = []
    monkeypatch.setattr(event_ingestion, "persist_payment", calls.append)

    event_ingestion.MyHandler()._on_super_chat(
        client, SimpleNamespace(price=20, uid=9, uname="u", message="sc", id=123,
                                start_time=int(start.replace(tzinfo=runtime_state.SHANGHAI).timestamp())),
    )
    runtime_state.CURRENT_SESSIONS[305] = 55
    metrics_runtime.start_session(55, 305, start)
    event_ingestion.release_ws_buffer(305, start, start)

    original, attached = calls
    assert original.target is None
    assert original.token == attached.token
    assert attached.target.session_id == 55 and attached.target.bucket_index == 0
    assert original.identities == ("sc:123",)
    assert original.steel and original.sc_log == ("u", "sc")


def test_delayed_guard_awards_keep_original_ws_segment(monkeypatch):
    from app import room_lifecycle

    room, sid = 305, 55
    start = datetime.datetime(2026, 8, 30, 12)
    ts = int(start.replace(tzinfo=runtime_state.SHANGHAI).timestamp())
    client = SimpleNamespace(room_id=room, health_snapshot=lambda: {"authenticated": True, "connected_at": 1})
    monkeypatch.setattr(runtime_state, "ROOM_CLIENTS", {room: client})
    monkeypatch.setattr(runtime_state, "STREAM_STARTS", {})
    monkeypatch.setattr(event_ingestion, "now_local", lambda: start)
    handler = event_ingestion.MyHandler()
    writes, delayed = [], []
    monkeypatch.setattr(event_ingestion, "persist_payment", writes.append)
    monkeypatch.setattr(handler, "_wait_for_attribution", delayed.append)
    room_lifecycle.ensure_room_state(room)

    def guard(uid):
        handler._on_user_toast_v2(client, SimpleNamespace(price=1900, start_time=ts, uid=uid, num=1,
                                                          guard_level=3, username="viewer"))
    live = {"cmd": "LIVE", "roomid": room, "live_time": ts}
    guard(1)  # Received before LIVE.
    handler.handle(client, live)
    guard(2)
    handler.handle(client, {"cmd": "PREPARING", "roomid": room, "send_time": ts * 1000})
    handler.handle(client, live)
    guard(3)
    runtime_state.CURRENT_SESSIONS[room] = sid
    metrics_runtime.start_session(sid, room, start)
    event_ingestion.release_ws_buffer(room, start, start)
    for write in delayed:
        write()
    assert [(e.uid, e.target.session_id if e.target else None) for e in writes] == [(1, None), (2, None), (3, sid)]


def test_handler_ignores_malformed_and_unknown_events():
    client = SimpleNamespace(room_id=302)
    handler = event_ingestion.MyHandler()
    handler.__getattribute__("_on_common_notice_danmaku")(client, SimpleNamespace(content_segments=[], content_text=""))
    handler.__getattribute__("_on_common_notice_danmaku")(client, SimpleNamespace(content_segments=[SimpleNamespace(text="u"), SimpleNamespace(text="unknown")], content_text="u unknown"))
    handler.__getattribute__("_on_danmaku")(SimpleNamespace(room_id=None), SimpleNamespace(is_mirror=False))
    for command in ("COMMON_ANIMATION", "POPULARITY_RED_POCKET_V2_WINNER_LIST", "STOP_LIVE_ROOM_LIST"):
        asyncio.run(handler.handle_async(client, {"cmd": command, "data": None}))


def test_gateway_returns_false_for_failed_http_response(monkeypatch):
    monkeypatch.setattr(runtime_state, "aiohttp_session", _FailedSession())
    assert asyncio.run(bilibili_gateway.fetch_room_info_and_update(303, update_uid=False)) is False


def test_guard_worker_cancellation_cleans_queue(monkeypatch):
    async def guard_counts(uid, room):
        return 1, 2, 3

    async def cancelled_sleep(seconds):
        raise asyncio.CancelledError

    runtime_state.ROOM_UIDS[304] = 99
    runtime_state.GUARD_FANS_QUEUE.put_nowait((304, None, None))
    monkeypatch.setattr(monitoring_jobs.bilibili_gateway, "fetch_guard_counts", guard_counts)
    monkeypatch.setattr(monitoring_jobs.asyncio, "sleep", cancelled_sleep)

    async def run():
        with pytest.raises(asyncio.CancelledError):
            await monitoring_jobs.guard_fans_worker()
        await asyncio.wait_for(runtime_state.GUARD_FANS_QUEUE.join(), timeout=1)

    asyncio.run(run())


def test_danmaku_scheduler_propagates_cancellation_without_flushing(monkeypatch):
    async def cancelled_sleep(_seconds):
        raise asyncio.CancelledError

    monkeypatch.setattr(monitoring_jobs.asyncio, "sleep", cancelled_sleep)
    monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {})

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(monitoring_jobs.danmaku_flush_scheduler())


@pytest.mark.parametrize(("seconds", "sponsors"), [(0, (7, 8)), (2100, (7, 8)), (2101, (0, 0)), (-1, (0, 0))])
def test_red_pocket_matches_room_and_lot_for_35_minutes_after_draw(monkeypatch, seconds, sponsors):
    from app.payment_attribution import Attribution

    events = []
    when = datetime.datetime(2026, 12, 9, 15)
    clock = [when]
    draw = int(when.replace(tzinfo=runtime_state.SHANGHAI).timestamp())
    monkeypatch.setattr(event_ingestion, "persist_payment", events.append)
    monkeypatch.setattr(event_ingestion, "now_local", lambda: clock[0])
    monkeypatch.setattr(event_ingestion, "attribution", Attribution())
    handler = event_ingestion.MyHandler()
    rooms = [SimpleNamespace(room_id=room) for room in (301, 302)]

    for client, payer in zip(rooms, (7, 8), strict=True):
        handler.handle(client, {"cmd": "POPULARITY_RED_POCKET_V2_NEW", "data": {
            "lot_id": 98, "rp_type": 2, "price": 9805, "start_time": draw - 600, "uid": payer,
        }})
        handler.handle(client, {"cmd": "POPULARITY_RED_POCKET_V2_WINNER_LIST", "data": {
            "lot_id": 98, "timestamp": draw, "rp_type": 2, "winner_info": [[51, "viewer", 1, 1]],
        }})
    assert events == []
    clock[0] = when + datetime.timedelta(seconds=seconds)
    for client in rooms:
        handler._on_user_toast_v2(client, SimpleNamespace(
            price=1900, num=1, start_time=draw + seconds, guard_level=3, unit="月",
            username="viewer", uid=51, payflow_id="toast-paid", lot_id=98, source=2,
        ))
    for event, room, sponsor in zip(events, (301, 302), sponsors, strict=True):
        assert (event.room_id, event.uid, event.coins) == (room, 51, 198_000)
        assert event.whale_shares == ((51, 1_900), (sponsor, 196_100))
        assert event.identities == (("guard:toast-paid", "guard:award:98:51") if sponsor else ("guard:toast-paid",))


def test_notice_keeps_uid_zero_even_with_matching_animation(monkeypatch):
    paid = []
    monkeypatch.setattr(event_ingestion, "persist_payment", paid.append)
    handler = event_ingestion.MyHandler()
    client = SimpleNamespace(room_id=301)
    handler.handle(client, {"cmd": "COMMON_ANIMATION", "data": {
        "uid": 8, "uname": "viewer", "gift_id": 34527, "order_id": "notice-order",
    }})
    for order in ("notice-order", ""):
        handler.handle(client, {"cmd": "COMMON_NOTICE_DANMAKU", "data": {
            "order_id": order, "content_segments": [{"text": "viewer"}, {"text": "干杯之旅"}],
        }})
    assert [(event.uid, event.identities, event.coins) for event in paid] == [
        (0, ("notice:notice-order",), 10000), (0, (), 10000),
    ]
