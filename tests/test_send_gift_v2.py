import base64
import datetime
from typing import override

import pytest

from app import event_ingestion, metrics_runtime, runtime_state
from app.blivedm.clients.ws_base import WebSocketClientBase
from app.blivedm.handlers import BaseHandler
from app.blivedm.models.web import (
    BlindGift,
    GiftData,
    GiftEffect,
    GiftMessage,
    MedalInfo,
    SendGiftV2,
    SendGiftV2Command,
    SendGiftV2Message,
)


def _field10(*gifts: GiftData) -> str:
    payload = b"".join(
        bytes([0x52, len(gift.dumps())]) + gift.dumps()
        for gift in gifts
    )
    return base64.b64encode(payload).decode("ascii")


def test_complete_send_gift_v2_log_preserves_each_gift_record():
    data: SendGiftV2Command = {
        "pb": _field10(
            GiftData(gift_id=101, gift_name="first", num=2, total_coin=2000),
            GiftData(gift_id=202, gift_name="second", num=3, total_coin=3000),
        )
    }

    messages = SendGiftV2Message.from_command(data)

    assert [(message.gift_id, message.gift_name, message.num) for message in messages] == [
        (101, "first", 2),
        (202, "second", 3),
    ]


def test_send_gift_v2_fills_outer_and_nested_fields_for_each_record():
    proto = SendGiftV2(
        uid=7,
        uname="viewer",
        face="face-url",
        medal=MedalInfo(anchor_uid=9, medal_level=5, medal_name="medal", guard_level=3),
        blind=BlindGift(original_gift_id=1, original_gift_name="box"),
        gift=[
            GiftData(
                gift_id=101,
                gift_name="first",
                num=2,
                price=100,
                total_coin=200,
                timestamp=1_700_000_000,
                tid="transaction-1",
                effect=GiftEffect(img_basic="gift-url"),
            )
        ],
    )
    data: SendGiftV2Command = {
        "pb": base64.b64encode(proto.dumps()).decode("ascii")
    }

    message = SendGiftV2Message.from_command(data)[0]

    assert message == GiftMessage(
        gift_name="first",
        num=2,
        uname="viewer",
        face="face-url",
        guard_level=3,
        uid=7,
        timestamp=1_700_000_000,
        gift_id=101,
        gift_img_basic="gift-url",
        price=100,
        total_coin=200,
        total_price=200,
        tid="transaction-1",
        medal_level=5,
        medal_name="medal",
        medal_ruid=9,
        is_blind_box=True,
        blind_cost_coin=200,
    )


def test_send_gift_v2_handler_emits_each_decoded_gift():
    received: list[tuple[int | None, int]] = []
    client = object.__new__(WebSocketClientBase)
    client.__dict__["_room_id"] = 31368705

    class RecordingHandler(BaseHandler):
        @override
        def _on_gift(self, client: WebSocketClientBase, message: GiftMessage) -> None:
            received.append((client.room_id, message.gift_id))

    handler = RecordingHandler()
    BaseHandler.handle(
        handler,
        client,
        {
            "cmd": "SEND_GIFT_V2",
            "data": {
                "pb": _field10(
                    GiftData(gift_id=101, gift_name="first", num=2),
                    GiftData(gift_id=202, gift_name="second", num=3),
                )
            },
        },
    )

    assert received == [(31368705, 101), (31368705, 202)]


def test_send_gift_v2_handler_persists_every_blind_box_record(monkeypatch: pytest.MonkeyPatch):
    proto = SendGiftV2(
        uid=7,
        uname="viewer",
        blind=BlindGift(original_gift_id=1, original_gift_name="box"),
        gift=[
            GiftData(gift_id=101, gift_name="first", num=2, price=100, total_coin=100, coin_type="gold"),
            GiftData(gift_id=202, gift_name="second", num=3, price=200, total_coin=200, coin_type="gold"),
        ],
    )
    command = {
        "cmd": "SEND_GIFT_V2",
        "data": {"pb": base64.b64encode(proto.dumps()).decode("ascii")},
    }
    events = []
    monkeypatch.setattr(event_ingestion, "persist_payment", events.append)
    monkeypatch.setattr(event_ingestion, "_dependencies", event_ingestion.EventDependencies(
        lambda: "202609", lambda price, cost: price - cost, lambda _msg: None,
    ))
    monkeypatch.setitem(runtime_state.CURRENT_SESSIONS, 31368705, 44)
    monkeypatch.setattr(metrics_runtime, "_buckets", {})
    metrics_runtime.start_session(44, 31368705, datetime.datetime(2026, 1, 1))

    client = object.__new__(WebSocketClientBase)
    client.__dict__["_room_id"] = 31368705
    handler: BaseHandler = event_ingestion.MyHandler()
    BaseHandler.handle(handler, client, command)

    assert [(event.coins, event.blind_count, event.blind_profit) for event in events] == [
        (200, 2, 100), (600, 3, 400),
    ]
    assert [event.target.session_id for event in events] == [44, 44]
