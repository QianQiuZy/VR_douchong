import base64
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from app import event_ingestion, runtime_state
from app.blivedm.models.web import GiftData, SendGiftV2


def test_gift_and_common_notice_convert_coins_to_rmb(monkeypatch):
    # Given: a live-room client and repository methods that record their arguments.
    calls = []
    client = SimpleNamespace(room_id=100)
    monkeypatch.setattr(event_ingestion.runtime_state, "CURRENT_SESSIONS", {100: 9})
    monkeypatch.setattr(
        event_ingestion.RoomStatsMonthly,
        "add_amounts",
        lambda room_id, month, **values: calls.append(("monthly", room_id, values)),
    )
    monkeypatch.setattr(
        event_ingestion.LiveSession,
        "add_values_by_id",
        lambda session_id, **values: calls.append(("session", session_id, values)),
    )
    monkeypatch.setattr(event_ingestion.RoomLiveStats, "add_metrics", lambda *args, **kwargs: None)
    monkeypatch.setattr(event_ingestion, "register_payer", lambda *args, **kwargs: None)

    # When: the handler replays a normal gift then a mapped common-notice gift.
    handler = event_ingestion.MyHandler()
    handler._on_gift(
        client,
        SimpleNamespace(
            coin_type="gold",
            total_price=2000,
            total_coin=2000,
            gift_name="test",
            num=2,
            uname="viewer",
            uid=1,
        ),
    )
    handler._on_common_notice_danmaku(
        client,
        SimpleNamespace(
            content_segments=[SimpleNamespace(text="viewer"), SimpleNamespace(text="干杯之旅")],
            content_text="viewer 干杯之旅",
        ),
    )

    # Then: both paths retain their original RMB conversion and repository field names.
    assert calls == [
        ("monthly", 100, {"gift": 2.0}),
        ("session", 9, {"gift": 2.0}),
        ("monthly", 100, {"gift": 10.0}),
        ("session", 9, {"gift": 10.0}),
    ]


@pytest.mark.parametrize("command", ["SEND_GIFT", "SEND_GIFT_V2"])
@pytest.mark.parametrize("buffered", [False, True], ids=["live", "awaiting-confirmation"])
@pytest.mark.parametrize(
    "gift_name,coin_type,total_coin",
    [("粉丝灯牌", "silver", 0), ("零元礼物", "gold", 0), ("银瓜子礼物", "silver", 5000)],
)
def test_nonpaid_gifts_do_not_enter_payment_accounting(
    monkeypatch, command, buffered, gift_name, coin_type, total_coin,
):
    room_id = 100
    monkeypatch.setattr(runtime_state, "CURRENT_SESSIONS", {room_id: 9} if not buffered else {})
    if buffered:
        runtime_state.await_live_segment(room_id)
    effects = Mock()
    monkeypatch.setattr(event_ingestion.RoomStatsMonthly, "add_amounts", effects.monthly)
    monkeypatch.setattr(event_ingestion.RoomLiveStats, "add_metrics", effects.daily)
    monkeypatch.setattr(event_ingestion.LiveSession, "add_values_by_id", effects.session)
    monkeypatch.setattr(event_ingestion, "record_payment", effects.bucket)
    monkeypatch.setattr(event_ingestion, "record_whale_revenue", effects.whale)
    monkeypatch.setattr(event_ingestion, "register_payer", effects.payer)
    if command == "SEND_GIFT":
        data = {
            "giftName": gift_name, "num": 2, "uname": "viewer", "uid": 1,
            "face": "", "guard_level": 0, "timestamp": 1794748269, "giftId": 1,
            "giftType": 0, "gift_info": {"img_basic": ""}, "action": "赠送",
            "price": 2500, "rnd": "", "coin_type": coin_type, "total_coin": total_coin, "tid": "",
        }
    else:
        proto = SendGiftV2(uid=1, gift=[GiftData(
            gift_id=1, gift_name=gift_name, num=2, coin_type=coin_type,
            price=2500, total_coin=total_coin, timestamp=1794748269,
        )])
        data = {"pb": base64.b64encode(proto.dumps()).decode("ascii")}

    event_ingestion.MyHandler().handle(SimpleNamespace(room_id=room_id), {"cmd": command, "data": data})

    assert effects.mock_calls == []
    if buffered:
        assert not runtime_state.WS_EVENT_BUFFERS[room_id].events
