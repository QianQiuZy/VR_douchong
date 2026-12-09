"""Real National Day blind package: 2026-10-03 XML, uid=4941873, ts=851.436.

The recorder emits two XML gift rows with the same raw. The fixture contains
that raw once: two awards, five boxes, 35 RMB gift value, 45 RMB cost, -10 profit.
"""

import datetime
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from app import event_ingestion as ingestion
from app import metrics_runtime
from app.blivedm.models.web import SendGiftV2Message


@pytest.fixture
def blind_package_raw():
    return json.loads(
        (Path(__file__).parent / "fixtures" / "send_gift_v2_blind_package.json").read_text(
            encoding="utf-8",
        ),
    )


def test_real_blind_package_preserves_both_awards(blind_package_raw):
    messages = SendGiftV2Message.from_command(blind_package_raw)
    assert [(m.gift_id, m.gift_name, m.num) for m in messages] == [
        (35926, "故邑呈笺", 2), (35925, "渡口衔风", 3),
    ]
    assert all(m.uid == 4941873 and m.is_blind_box is True for m in messages)
    assert [m.total_price for m in messages] == [20000, 15000]
    assert [m.total_coin for m in messages] == [10000, 5000]
    assert [m.blind_cost_coin for m in messages] == [18000, 27000]
    assert len({m.tid for m in messages}) == 2
    assert sum(m.num for m in messages) == 5
    assert sum(m.total_price for m in messages) == 35000
    assert sum(m.total_price - m.blind_cost_coin for m in messages) == -10000


@pytest.mark.parametrize("session_id", [44, None])
def test_real_blind_package_persists_positive_and_negative_profit(
    blind_package_raw, monkeypatch, session_id,
):
    room_id = 1820703922
    monkeypatch.setattr(ingestion.runtime_state, "CURRENT_SESSIONS", {room_id: session_id})
    events = []
    monkeypatch.setattr(ingestion, "persist_payment", events.append)
    if session_id:
        monkeypatch.setattr(metrics_runtime, "_buckets", {})
        metrics_runtime.start_session(session_id, room_id, datetime.datetime(2026, 10, 1))

    ingestion.MyHandler().handle(
        SimpleNamespace(room_id=room_id), {"cmd": "SEND_GIFT_V2", "data": blind_package_raw},
    )

    assert len(events) == 2
    assert [(e.room_id, e.event_time.strftime("%Y%m"), e.coins, e.blind_count, e.blind_profit) for e in events] == [
        (room_id, "202610", 20000, 2, 20), (room_id, "202610", 15000, 3, -120),
    ]
    assert len({event.identities for event in events}) == 2
    assert [event.target.session_id if event.target else None for event in events] == [session_id, session_id]
