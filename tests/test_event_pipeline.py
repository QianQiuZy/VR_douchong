import asyncio
import datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app import bilibili_gateway, event_ingestion, monitoring_jobs, runtime_state


@pytest.fixture(autouse=True)
def isolated_event_state(monkeypatch):
    for name in ("CURRENT_SESSIONS", "LAST_STATUS", "DANMAKU_PENDING", "ROOM_UIDS"):
        monkeypatch.setattr(runtime_state, name, {})
    monkeypatch.setattr(runtime_state, "GUARD_FANS_QUEUE", asyncio.Queue())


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
    monkeypatch.setattr(event_ingestion.RoomStatsMonthly, "add_amounts", lambda *args, **kwargs: calls.append(("monthly", kwargs)))
    monkeypatch.setattr(event_ingestion.LiveSession, "add_values_by_id", lambda *args, **kwargs: calls.append(("session", kwargs)))
    monkeypatch.setattr(event_ingestion.RoomLiveStats, "add_metrics", lambda *args, **kwargs: None)
    monkeypatch.setattr(event_ingestion, "register_payer", lambda *args, **kwargs: None)
    monkeypatch.setattr(event_ingestion.SuperChatLog, "log_sc", lambda *args, **kwargs: calls.append(("sc", kwargs)))
    handler = event_ingestion.MyHandler()
    handler.__getattribute__("_on_gift")(client, SimpleNamespace(coin_type="gold", total_price=1000, total_coin=1000, gift_name="gift", num=1, uname="u", uid=1))
    handler.__getattribute__("_on_user_toast_v2")(client, SimpleNamespace(price=1000, num=1, guard_level=3, username="u", uid=1))
    handler.__getattribute__("_on_super_chat")(client, SimpleNamespace(price=30, uname="u", uid=1, message="sc", time=1_700_000_000))
    handler.__getattribute__("_on_common_notice_danmaku")(client, SimpleNamespace(content_segments=[SimpleNamespace(text="u"), SimpleNamespace(text="干杯之旅")], content_text="u 干杯之旅"))
    handler.__getattribute__("_on_danmaku")(
        client,
        SimpleNamespace(is_mirror=False, privilege_type=0, timestamp=1_775_000_000),
    )
    pending = runtime_state.DANMAKU_PENDING[301].monthly["202604"]
    assert pending.total == 1
    assert pending.normal == 1
    assert [name for name, _ in calls] == ["monthly", "session", "monthly", "session", "monthly", "session", "sc", "monthly", "session"]


def test_captain_purchase_is_recorded_once_across_paired_commands(monkeypatch):
    room_id = 309
    client = SimpleNamespace(room_id=room_id)
    runtime_state.CURRENT_SESSIONS[room_id] = 44
    calls = []
    monkeypatch.setattr(event_ingestion.RoomStatsMonthly, "add_amounts", lambda *args, **kwargs: calls.append("monthly"))
    monkeypatch.setattr(event_ingestion.LiveSession, "add_values_by_id", lambda *args, **kwargs: calls.append("session"))
    monkeypatch.setattr(event_ingestion.RoomLiveStats, "add_metrics", lambda *args, **kwargs: calls.append("daily"))
    monkeypatch.setattr(event_ingestion, "register_payer", lambda *args, **kwargs: calls.append("payer"))
    monkeypatch.setattr(event_ingestion, "record_payment", lambda *args, **kwargs: calls.append("15m"))
    message = SimpleNamespace(
        price=1680,
        num=1,
        guard_level=3,
        username="edeN滸",
        uid=246954,
        start_time=1_756_526_059,
    )

    handler = event_ingestion.MyHandler()
    handler.__getattribute__("_on_buy_guard")(client, message)
    handler.__getattribute__("_on_user_toast_v2")(client, message)

    assert calls == ["monthly", "session", "payer", "daily", "15m"]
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
        (3, 3, 200000, "*3天", 0, 600000),
    ],
)
def test_toast_guard_records_same_package_value_at_every_scope(
    monkeypatch, level, num, raw_price, unit, source, expected_coins,
):
    room_id, session_id, uid = 1820703922, 44, 7
    timestamp = 1794748269
    when = datetime.datetime(2026, 11, 15, 21, 11, 9)
    runtime_state.CURRENT_SESSIONS[room_id] = session_id
    monthly, daily, session, bucket, whale, payer = (Mock(return_value=None) for _ in range(6))
    monkeypatch.setattr(event_ingestion.RoomStatsMonthly, "add_amounts", monthly)
    monkeypatch.setattr(event_ingestion.RoomLiveStats, "add_metrics", daily)
    monkeypatch.setattr(event_ingestion.LiveSession, "add_values_by_id", session)
    monkeypatch.setattr(event_ingestion, "record_payment", bucket)
    monkeypatch.setattr(event_ingestion, "record_whale_revenue", whale)
    monkeypatch.setattr(event_ingestion, "register_payer", payer)
    payload = {
        "sender_uinfo": {"uid": uid, "base": {"name": "viewer"}},
        "guard_info": {"guard_level": level, "start_time": timestamp, "end_time": timestamp},
        "pay_info": {"price": raw_price, "num": num, "unit": unit},
        "gift_info": {"gift_id": 1},
        "option": {"source": source},
        "toast_msg": "",
    }
    event_ingestion.MyHandler().handle(
        SimpleNamespace(room_id=room_id), {"cmd": "USER_TOAST_MSG_V2", "data": payload},
    )

    value = expected_coins / 1000
    monthly.assert_called_once_with(room_id, "202611", guard=value)
    daily.assert_called_once_with(
        room_id, when.date(), gift=0.0, guard=value, super_chat=0.0, payer_count=None, steel_coin_delta=0,
    )
    session.assert_called_once_with(session_id, guard=value)
    bucket.assert_called_once_with(session_id, when, payer_added=False, guard=value)
    whale.assert_called_once_with(
        room_id, "202611", uid, expected_coins, f"guard:{room_id}:{uid}:{timestamp}:{level}:{num}:{raw_price}", "guard",
    )
    payer.assert_called_once()


def test_super_chat_recovers_open_session_before_runtime_bucket_write(monkeypatch):
    client = SimpleNamespace(room_id=305)
    runtime_state.CURRENT_SESSIONS.pop(305, None)
    calls = []
    registration = SimpleNamespace(
        session=SimpleNamespace(size=1),
        monthly=SimpleNamespace(size=1),
        daily=SimpleNamespace(size=1),
        bucket=SimpleNamespace(added=True),
        steel_coin=None,
    )
    monkeypatch.setattr(event_ingestion.LiveSession, "find_open_session", lambda room_id: (55, datetime.datetime(2026, 8, 30, 12, 0).astimezone().replace(tzinfo=None)))
    monkeypatch.setattr(event_ingestion, "restore_session", lambda *args, **kwargs: calls.append(("start", args)))
    monkeypatch.setattr(event_ingestion, "register_payer", lambda *args, **kwargs: registration)
    monkeypatch.setattr(event_ingestion.RoomStatsMonthly, "add_amounts", lambda *args, **kwargs: None)
    monkeypatch.setattr(event_ingestion.RoomStatsMonthly, "set_payer_count", lambda *args, **kwargs: None)
    monkeypatch.setattr(event_ingestion.LiveSession, "add_values_by_room_open", lambda *args, **kwargs: None)
    monkeypatch.setattr(event_ingestion.LiveSession, "set_payer_count", lambda *args, **kwargs: None)
    monkeypatch.setattr(event_ingestion.RoomLiveStats, "add_metrics", lambda *args, **kwargs: None)
    monkeypatch.setattr(event_ingestion.SuperChatLog, "log_sc", lambda *args, **kwargs: None)
    monkeypatch.setattr(event_ingestion, "record_payment", lambda *args, **kwargs: calls.append(("payment", args)))

    event_ingestion.MyHandler().__getattribute__("_on_super_chat")(
        client,
        SimpleNamespace(price=20, uid=9, uname="u", message="sc", start_time=None),
    )

    assert runtime_state.CURRENT_SESSIONS[305] == 55
    assert [name for name, _ in calls] == ["start", "payment"]
    assert calls[1][1][0] == 55
    runtime_state.CURRENT_SESSIONS.pop(305, None)


def test_handler_ignores_malformed_and_unknown_events():
    client = SimpleNamespace(room_id=302)
    handler = event_ingestion.MyHandler()
    handler.__getattribute__("_on_common_notice_danmaku")(client, SimpleNamespace(content_segments=[], content_text=""))
    handler.__getattribute__("_on_common_notice_danmaku")(client, SimpleNamespace(content_segments=[SimpleNamespace(text="u"), SimpleNamespace(text="unknown")], content_text="u unknown"))
    handler.__getattribute__("_on_danmaku")(SimpleNamespace(room_id=None), SimpleNamespace(is_mirror=False))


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
