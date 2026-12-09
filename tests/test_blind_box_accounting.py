"""Regression for the 2026-10-21 cotton-candy blind-box award."""

import base64
import datetime
from types import SimpleNamespace

import pytest

from app import event_ingestion as ingestion
from app import metrics_runtime
from app.blivedm.models.web import SendGiftV2Message


def _varint(value):
    result = bytearray()
    while value > 127:
        result.append((value & 127) | 128)
        value >>= 7
    result.append(value)
    return bytes(result)


def _integer(number, value):
    return _varint(number << 3) + _varint(value)


def _blob(number, value):
    value = value.encode() if isinstance(value, str) else value
    return _varint((number << 3) | 2) + _varint(len(value)) + value


def _packet(num, price, total_coin, blind_price):
    # Encode independently of the production protobuf models.
    blind = _integer(2, 32251) + _blob(3, "心动盲盒") + _integer(6, blind_price)
    gift = b"".join([
        _integer(1, 32126), _blob(2, "棉花糖"), _integer(3, num),
        _integer(5, price), _integer(6, total_coin), _integer(7, 15000),
        _blob(8, "gold"), _blob(9, "4830033891890976256"),
        _integer(10, 1792514248),
    ])
    payload = _integer(1, 50269896) + _blob(2, "viewer") + _blob(9, blind) + _blob(10, gift)
    return {"pb": base64.b64encode(payload).decode()}


@pytest.mark.parametrize(
    "num,price,total_coin,blind_price,cost,profit",
    [
        (1, 9000, 9000, 15000, 15000, -60),
        (1, 15000, 15000, 15000, 15000, 0),
        (2, 9000, 9000, 15000, 30000, -120),
        (1, 9000, 15000, 0, 15000, -60),
        (1, 9000, 0, 0, None, 0),
        (1, 0, 0, 15000, 15000, -150),
    ],
)
@pytest.mark.parametrize("session_id", [44, None])
def test_blind_box_writes_cost_based_profit_without_changing_revenue(
    monkeypatch, caplog, num, price, total_coin, blind_price, cost, profit, session_id,
):
    raw = _packet(num, price, total_coin, blind_price)
    message, = SendGiftV2Message.from_command(raw)
    assert message.is_blind_box is True
    assert message.blind_cost_coin == cost
    assert (message.total_price, message.total_coin) == (price * num, total_coin)

    calls = []
    room_id = 1820703922
    when = datetime.datetime(2026, 10, 21, 0, 37, 28)
    monkeypatch.setattr(ingestion.runtime_state, "CURRENT_SESSIONS", {room_id: session_id})
    monkeypatch.setattr(ingestion, "persist_payment", calls.append)
    if session_id is not None:
        monkeypatch.setattr(metrics_runtime, "_buckets", {})
        metrics_runtime.start_session(session_id, room_id, when)

    ingestion.MyHandler().handle(
        SimpleNamespace(room_id=room_id), {"cmd": "SEND_GIFT_V2", "data": raw},
    )

    event, = calls
    assert (event.room_id, event.event_time, event.uid, event.coins) == (room_id, when, 50269896, price * num)
    assert event.identities == ("gift:4830033891890976256:32126:0",)
    assert (event.blind_count, event.blind_profit) == (num, profit)
    if session_id:
        assert (event.target.session_id, event.target.bucket_index) == (session_id, 0)
    else:
        assert event.target is None
    if cost is None:
        assert "盲盒成本未知" in caplog.text
