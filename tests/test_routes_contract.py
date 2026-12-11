"""Characterization: the seven FastAPI routes gift.py exposes.

Each test isolates the route to what a single FastAPI ``TestClient`` call
observes: HTTP status, JSON shape (top-level keys, per-item keys), and the
error strings the current implementation ships.  DB work is stubbed with
an in-memory session so no MySQL is touched.  Bilibili is never contacted.

Coverage matrix (mirrors api.md and gift.py lines 3151-3712):

  1. POST /add/room                 - 401 no key, 400 bad payload, 200/409 happy
  2. POST /delete/room              - 401 no key, 400 bad payload, 200/404 happy
  3. GET  /gift                     - list<obj>, current-month with current_concurrency
  4. GET  /gift/by_month            - list<obj>, historical dropped current_concurrency
  5. GET  /gift/live_sessions       - {room_id,month,sessions[]}, 400 on bad input
  6. GET  /gift/attention           - {room_id,month,attention[]}, 400 on bad month
  7. GET  /gift/sc                  - {room_id,month,list[]}, 400 on bad input
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from app.models import RoomLiveStats


class _StubQuery:
    """A minimal query stand-in whose terminals return no rows / defaults."""

    def filter_by(self, **_kwargs: Any) -> _StubQuery:
        return self

    def filter(self, *_args: Any, **_kwargs: Any) -> _StubQuery:
        return self

    def order_by(self, *_args: Any, **_kwargs: Any) -> _StubQuery:
        return self

    def distinct(self) -> _StubQuery:
        return self

    def all(self) -> list[Any]:
        return []

    def first(self) -> None:
        return None

    def scalar(self) -> None:
        return None

    def one(self) -> tuple[int, int]:
        return 0, 0


class _StubResult:
    def fetchall(self) -> list[Any]:
        return []

    def scalar(self) -> int:
        return 0

    def one(self) -> tuple[int, int]:
        return 0, 0


class _StubSession:
    def connection(self) -> _StubSession:
        return self

    def query(self, *_args: Any, **_kwargs: Any) -> _StubQuery:
        return _StubQuery()

    def execute(self, *_args: Any, **_kwargs: Any) -> _StubResult:
        return _StubResult()

    def rollback(self) -> None:
        return None

    def commit(self) -> None:
        return None

    def close(self) -> None:
        return None


def _empty_month_aggregate(
    _cls: type[RoomLiveStats],
    room_ids: list[int],
    _month: str,
    session: Session | None = None,
    metadata=None,
) -> dict[int, tuple[int, int]]:
    _ = session
    _ = metadata
    return {room_id: (0, 0) for room_id in room_ids}


def _empty_month_steel_coin(
    _cls: type[RoomLiveStats],
    room_ids: list[int],
    _month: str,
    session: Session | None = None,
    metadata=None,
) -> dict[int, int]:
    _ = session
    _ = metadata
    return {room_id: 0 for room_id in room_ids}


@pytest.fixture()
def client(gift_module) -> TestClient:
    return TestClient(gift_module.app)


@pytest.fixture()
def isolated_db(gift_module, monkeypatch):
    """Every ``Session()`` call inside a route returns the stub session."""
    monkeypatch.setattr(gift_module, "Session", lambda: _StubSession())
    monkeypatch.setattr(
        gift_module.RoomLiveStats,
        "month_aggregate_for_month",
        classmethod(_empty_month_aggregate),
    )
    monkeypatch.setattr(
        gift_module.RoomLiveStats,
        "month_steel_coin_for_month",
        classmethod(_empty_month_steel_coin),
    )
    monkeypatch.setattr(gift_module, "sc_log_table_exists", lambda name: False)
    from app import api_app

    monkeypatch.setattr(
        api_app,
        "inspect",
        lambda _connection: SimpleNamespace(
            has_table=lambda _name: False,
            get_columns=lambda _name: [],
        ),
    )


class TestAddRoomRoute:
    def test_missing_api_key_returns_401_with_missing_key_error(self, client, gift_module):
        response = client.post("/add/room", json={"room_id": 12345, "room_anchors": "X"})
        assert response.status_code == 401
        assert response.json() == {"error": "缺少 API 密钥"}

    def test_wrong_api_key_returns_401_with_invalid_error(self, client, gift_module):
        response = client.post(
            "/add/room",
            json={"room_id": 12345, "room_anchors": "X"},
            headers={"X-API-Key": "wrong-key"},
        )
        assert response.status_code == 401
        assert response.json() == {"error": "API 密钥无效"}

    def test_missing_room_id_returns_400(self, client, gift_module):
        response = client.post(
            "/add/room",
            json={"room_anchors": "X"},
            headers={"X-API-Key": gift_module.API_SECRET},
        )
        assert response.status_code == 400
        assert response.json() == {"error": "room_id 必填"}

    def test_non_integer_room_id_returns_400(self, client, gift_module):
        response = client.post(
            "/add/room",
            json={"room_id": "not-a-number", "room_anchors": "X"},
            headers={"X-API-Key": gift_module.API_SECRET},
        )
        assert response.status_code == 400
        assert response.json() == {"error": "room_id 必须为整数"}

    def test_negative_room_id_returns_400(self, client, gift_module):
        response = client.post(
            "/add/room",
            json={"room_id": -1, "room_anchors": "X"},
            headers={"X-API-Key": gift_module.API_SECRET},
        )
        assert response.status_code == 400
        assert response.json() == {"error": "room_id 必须为正整数"}

    def test_missing_room_anchors_returns_400(self, client, gift_module):
        response = client.post(
            "/add/room",
            json={"room_id": 12345},
            headers={"X-API-Key": gift_module.API_SECRET},
        )
        assert response.status_code == 400
        assert response.json() == {"error": "room_anchors 必填"}

    def test_empty_room_anchors_returns_400(self, client, gift_module):
        response = client.post(
            "/add/room",
            json={"room_id": 12345, "room_anchors": "   "},
            headers={"X-API-Key": gift_module.API_SECRET},
        )
        assert response.status_code == 400
        assert response.json() == {"error": "room_anchors 必须为非空字符串"}

    def test_bearer_token_is_accepted_authentication(self, client, gift_module, monkeypatch):
        monkeypatch.setattr(gift_module, "add_room_async", lambda rid, name: None)
        response = client.post(
            "/add/room",
            json={"room_id": 12345, "room_anchors": "X"},
            headers={"Authorization": f"Bearer {gift_module.API_SECRET}"},
        )
        # MAIN_LOOP is None under tests -> 500 is the current documented failure mode.
        assert response.status_code == 500
        assert response.json() == {"error": "添加房间失败"}

    def test_body_api_key_is_accepted(self, client, gift_module, monkeypatch):
        monkeypatch.setattr(gift_module, "add_room_async", lambda rid, name: None)
        response = client.post(
            "/add/room",
            json={"room_id": 12345, "room_anchors": "X", "api_key": gift_module.API_SECRET},
        )
        assert response.status_code == 500
        assert response.json() == {"error": "添加房间失败"}

    def test_success_shape_from_add_room_async(self, client, gift_module, monkeypatch):
        monkeypatch.setattr(gift_module, "add_room_async", lambda rid, name: None)
        monkeypatch.setattr(
            gift_module,
            "_run_in_main_loop",
            lambda coro, timeout=30: (True, "房间已添加并启动任务"),
        )
        response = client.post(
            "/add/room",
            json={"room_id": 55555, "room_anchors": "Anchor55555"},
            headers={"X-API-Key": gift_module.API_SECRET},
        )
        assert response.status_code == 200
        assert response.json() == {"ok": True, "room_id": 55555, "message": "房间已添加并启动任务"}

    def test_conflict_returns_409_from_add_room_async(self, client, gift_module, monkeypatch):
        monkeypatch.setattr(gift_module, "add_room_async", lambda rid, name: None)
        monkeypatch.setattr(
            gift_module, "_run_in_main_loop", lambda coro, timeout=30: (False, "房间已存在")
        )
        response = client.post(
            "/add/room",
            json={"room_id": 55555, "room_anchors": "Anchor55555"},
            headers={"X-API-Key": gift_module.API_SECRET},
        )
        assert response.status_code == 409
        assert response.json() == {"ok": False, "room_id": 55555, "message": "房间已存在"}


class TestDeleteRoomRoute:
    def test_missing_api_key_returns_401(self, client, gift_module):
        response = client.post("/delete/room", json={"room_id": 12345, "room_anchors": "X"})
        assert response.status_code == 401
        assert response.json() == {"error": "缺少 API 密钥"}

    def test_wrong_api_key_returns_401(self, client, gift_module):
        response = client.post(
            "/delete/room",
            json={"room_id": 12345, "room_anchors": "X"},
            headers={"X-API-Key": "nope"},
        )
        assert response.status_code == 401
        assert response.json() == {"error": "API 密钥无效"}

    def test_missing_room_id_returns_400(self, client, gift_module):
        response = client.post(
            "/delete/room",
            json={"room_anchors": "X"},
            headers={"X-API-Key": gift_module.API_SECRET},
        )
        assert response.status_code == 400
        assert response.json() == {"error": "room_id 必填"}

    def test_success_returns_200_shape(self, client, gift_module, monkeypatch):
        monkeypatch.setattr(gift_module, "delete_room_async", lambda rid: None)
        monkeypatch.setattr(
            gift_module,
            "_run_in_main_loop",
            lambda coro, timeout=30: (True, "房间已删除并停止任务"),
        )
        response = client.post(
            "/delete/room",
            json={"room_id": 12345, "room_anchors": "X"},
            headers={"X-API-Key": gift_module.API_SECRET},
        )
        assert response.status_code == 200
        assert response.json() == {"ok": True, "room_id": 12345, "message": "房间已删除并停止任务"}

    def test_not_found_returns_404(self, client, gift_module, monkeypatch):
        monkeypatch.setattr(gift_module, "delete_room_async", lambda rid: None)
        monkeypatch.setattr(
            gift_module, "_run_in_main_loop", lambda coro, timeout=30: (False, "房间不存在")
        )
        response = client.post(
            "/delete/room",
            json={"room_id": 99999999, "room_anchors": "X"},
            headers={"X-API-Key": gift_module.API_SECRET},
        )
        assert response.status_code == 404
        assert response.json() == {"ok": False, "room_id": 99999999, "message": "房间不存在"}


class TestGiftCurrentMonthRoute:
    def test_empty_rooms_returns_empty_list(self, client, gift_module, isolated_db, monkeypatch):
        monkeypatch.setattr(gift_module, "_room_ids_for_month", lambda m, include_config=True, session=None, *, metadata=None: [])
        response = client.get("/gift")
        assert response.status_code == 200
        assert response.json() == []

    def test_one_room_returns_frozen_key_set_including_current_concurrency(
        self, client, gift_module, isolated_db, monkeypatch
    ):
        monkeypatch.setattr(gift_module, "_room_ids_for_month", lambda m, include_config=True, session=None, *, metadata=None: [111111])
        response = client.get("/gift")
        assert response.status_code == 200
        payload = response.json()
        assert isinstance(payload, list)
        assert len(payload) == 1
        item = payload[0]
        assert set(item.keys()) == {
            "room_id",
            "anchor_name",
            "attention",
            "status",
            "gift",
            "guard",
            "super_chat",
            "payer_count",
            "steel_coin_count",
            "blind_box_count",
            "blind_box_profit",
            "live_duration",
            "effective_days",
            "live_time",
            "title",
            "month",
            "guard_1",
            "guard_2",
            "guard_3",
            "fans_count",
            "current_concurrency",
            "whale_dependency",
            "danmaku",
        }
        assert item["room_id"] == 111111
        assert item["month"] == gift_module.month_str()
        assert item["status"] == 0
        assert item["current_concurrency"] is None
        assert item["live_duration"] == "00:00:00"
        assert item["whale_dependency"] == {
            "status": "unavailable",
            "top1": None,
            "top5": None,
            "top10": None,
            "top1_percent": None,
        }
        assert item["danmaku"] == {
            "total": None,
            "emoticon": None,
            "captain": None,
            "admiral": None,
            "governor": None,
            "normal": None,
            "user_count": None,
            "dependency": {
                "status": "partial",
                "top1": None,
                "top5": None,
                "top10": None,
                "top1_percent": None,
            },
        }


class TestGiftByMonthRoute:
    def test_current_month_shape_matches_gift(self, client, gift_module, isolated_db, monkeypatch):
        monkeypatch.setattr(gift_module, "_room_ids_for_month", lambda m, include_config=True, session=None, *, metadata=None: [111111])
        response = client.get("/gift/by_month")
        assert response.status_code == 200
        payload = response.json()
        assert len(payload) == 1
        # by_month never emits current_concurrency (asymmetric with /gift).
        assert "current_concurrency" not in payload[0]
        assert set(payload[0].keys()) == {
            "room_id",
            "anchor_name",
            "attention",
            "status",
            "gift",
            "guard",
            "super_chat",
            "payer_count",
            "steel_coin_count",
            "blind_box_count",
            "blind_box_profit",
            "live_duration",
            "effective_days",
            "live_time",
            "title",
            "month",
            "guard_1",
            "guard_2",
            "guard_3",
            "fans_count",
            "whale_dependency",
            "danmaku",
        }
        assert payload[0]["whale_dependency"]["status"] == "unavailable"

    def test_historical_month_uses_placeholder_live_time_and_null_metrics(
        self, client, gift_module, isolated_db, monkeypatch
    ):
        monkeypatch.setattr(gift_module, "_room_ids_for_month", lambda m, include_config=True, session=None, *, metadata=None: [111111])
        response = client.get("/gift/by_month", params={"month": "190001"})
        assert response.status_code == 200
        item = response.json()[0]
        assert item["month"] == "190001"
        assert item["live_time"] == "0000-00-00 00:00:00"
        assert item["title"] == ""
        assert item["status"] == 0
        assert item["guard_1"] is None
        assert item["guard_2"] is None
        assert item["guard_3"] is None
        assert item["fans_count"] is None
        assert item["whale_dependency"] == {
            "status": "unavailable",
            "top1": None,
            "top5": None,
            "top10": None,
            "top1_percent": None,
        }


class TestGiftLiveSessionsRoute:
    @pytest.mark.parametrize("month", [None, "200101"])
    def test_session_returns_nested_danmaku_and_optional_15m_stats(
        self, client, gift_module, monkeypatch, month
    ):
        from app import api_app

        row = SimpleNamespace(
            id=44,
            start_time=api_app.datetime.datetime(2026, 9, 1, 12, 0, 0),
            end_time=api_app.datetime.datetime(2026, 9, 1, 13, 0, 0),
            title="live",
            gift=0.0,
            guard=0.0,
            super_chat=0.0,
            payer_count=0,
            blind_box_count=0,
            blind_box_profit=0,
            danmaku_count=10,
            captain_danmaku_count=1,
            admiral_danmaku_count=2,
            governor_danmaku_count=3,
            normal_danmaku_count=4,
            emoticon_danmaku_count=2,
            danmaku_user_count=3,
            danmaku_status="archived",
            danmaku_top1_ratio=0.33333333,
            danmaku_top5_ratio=0.9,
            danmaku_top10_ratio=0.9,
            danmaku_top1pct_ratio=0.33333333,
            start_guard_1=None,
            start_guard_2=None,
            start_guard_3=None,
            start_fans_count=None,
            start_attention=None,
            end_guard_1=None,
            end_guard_2=None,
            end_guard_3=None,
            end_fans_count=None,
            end_attention=None,
            avg_concurrency=None,
            max_concurrency=None,
        )

        class _Query:
            def filter(self, *_args):
                return self

            def order_by(self, *_args):
                return self

            def all(self):
                return [row]

        class _Session:
            def query(self, *_args):
                return _Query()

            def connection(self):
                return self

            def close(self) -> None:
                return None

            def rollback(self) -> None:
                return None

        monkeypatch.setattr(gift_module, "Session", lambda: _Session())
        stats_calls = []

        def session_stats(_session, session_id, *_args):
            stats_calls.append(session_id)
            return [{"bucket_index": 0}]

        monkeypatch.setattr(api_app, "_session_15m_stats", session_stats)
        monkeypatch.setattr(
            api_app,
            "inspect",
            lambda _connection: SimpleNamespace(
                has_table=lambda _name: False,
                get_columns=lambda _name: [],
            ),
        )

        params = {"room_id": 111111, "month": month or gift_module.month_str()}
        response = client.get("/gift/live_sessions", params=params)
        assert response.status_code == 200
        session = response.json()["sessions"][0]
        assert {key for key in session if "danmaku" in key} == {"danmaku"}
        assert type(session["danmaku"]["total"]) is int
        assert session["danmaku"] == {
            "total": 10,
            "emoticon": 2,
            "captain": 1,
            "admiral": 2,
            "governor": 3,
            "normal": 4,
            "user_count": 3,
            "dependency": {
                "status": "archived",
                "top1": 0.3333,
                "top5": 0.9,
                "top10": 0.9,
                "top1_percent": 0.3333,
            },
        }
        assert "stats_15m" not in session
        assert stats_calls == []

        for option in ("1", "true"):
            response = client.get("/gift/live_sessions", params={**params, "stats_15m": option})
            assert response.status_code == 200
            assert response.json()["sessions"] == [{**session, "stats_15m": [{"bucket_index": 0}]}]
        assert stats_calls == [44, 44]

    def test_historical_15m_stats_query_uses_concrete_archive_table(
        self, gift_module, monkeypatch
    ):
        from app import api_app

        captured: dict[str, str] = {}

        class _Result:
            def fetchall(self) -> list[tuple[int, ...]]:
                return []

        class _Session:
            def execute(self, statement, _parameters):
                captured["sql"] = str(statement)
                return _Result()

            def connection(self):
                return self

        monkeypatch.setattr(gift_module, "sc_log_table_exists", lambda _name: True)
        monkeypatch.setattr(
            api_app,
            "inspect",
            lambda _connection: SimpleNamespace(
                has_table=lambda _table: True,
                get_columns=lambda _table: [],
            ),
        )

        api_app._session_15m_stats(_Session(), 14500, "202608")

        assert "FROM `live_session_15m_stats_202608`" in captured["sql"]

    def test_15m_stats_include_nested_danmaku_counts(self, gift_module):
        from app import api_app

        item = api_app._format_15m_stats(
            (1, None, None, 1.0, 2.0, 3.0, 4, 5, 6, 1, 2, 3, 4, 7.0, 8, 9, 10, 5, 2)
        )

        assert {key for key in item if "danmaku" in key} == {"danmaku"}
        assert item["danmaku"] == {
            "total": 6,
            "emoticon": 2,
            "captain": 1,
            "admiral": 2,
            "governor": 3,
            "normal": 4,
            "user_count": 5,
        }
        assert item["avg_concurrency"] == 7.0
        assert item["max_concurrency"] == 8
        assert item["sample_count"] == 9
        assert item["payer_count"] == 10

    def test_15m_stats_missing_new_columns_return_null(self, gift_module):
        from app import api_app

        item = api_app._format_15m_stats(
            {
                "bucket_index": 1,
                "start_time": None,
                "end_time": None,
                "gift": 0,
                "guard": 0,
                "super_chat": 0,
                "blind_box_count": 0,
                "blind_box_profit": 0,
                "avg_concurrency": None,
                "max_concurrency": None,
                "sample_count": 0,
                "payer_count": 0,
            }
        )

        assert item["danmaku"] == {
            "total": 0,
            "emoticon": None,
            "captain": None,
            "admiral": None,
            "governor": None,
            "normal": None,
            "user_count": None,
        }

    def test_historical_session_query_selects_null_for_missing_new_columns(
        self, client, gift_module, monkeypatch
    ):
        from app import api_app

        captured: dict[str, str] = {}

        class _Result:
            def fetchall(self) -> list[tuple[int, ...]]:
                return []

        class _Session:
            def execute(self, statement, _parameters):
                captured["sql"] = str(statement)
                return _Result()

            def connection(self):
                return self

            def rollback(self) -> None:
                return None

            def close(self) -> None:
                return None

        old_columns = {
            "id", "start_time", "end_time", "title", "gift", "guard", "super_chat",
            "blind_box_count", "blind_box_profit", "danmaku_count", "start_guard_1",
            "start_guard_2", "start_guard_3", "start_fans_count", "start_attention",
            "end_guard_1", "end_guard_2", "end_guard_3", "end_fans_count",
            "end_attention", "avg_concurrency", "max_concurrency", "payer_count",
        }
        monkeypatch.setattr(gift_module, "Session", lambda: _Session())
        monkeypatch.setattr(gift_module, "sc_log_table_exists", lambda _name: True)
        monkeypatch.setattr(
            api_app,
            "inspect",
            lambda _connection: SimpleNamespace(
                has_table=lambda _table: True,
                get_columns=lambda _table: [{"name": name} for name in old_columns]
            ),
        )

        response = client.get(
            "/gift/live_sessions", params={"room_id": 111111, "month": "202608"}
        )

        assert response.status_code == 200
        assert "NULL AS captain_danmaku_count" in captured["sql"]
        assert "NULL AS admiral_danmaku_count" in captured["sql"]
        assert "NULL AS governor_danmaku_count" in captured["sql"]
        assert "NULL AS normal_danmaku_count" in captured["sql"]
        assert "NULL AS emoticon_danmaku_count" in captured["sql"]

    def test_missing_room_id_defaults_to_zero_and_returns_400(self, client, gift_module, isolated_db):
        response = client.get("/gift/live_sessions")
        assert response.status_code == 400
        assert response.json() == {"error": "room_id 必填且需为正整数"}

    def test_non_integer_room_id_returns_400(self, client, gift_module, isolated_db):
        response = client.get("/gift/live_sessions", params={"room_id": "abc"})
        assert response.status_code == 400
        assert response.json() == {"error": "room_id 参数无效"}

    def test_negative_room_id_returns_400(self, client, gift_module, isolated_db):
        response = client.get("/gift/live_sessions", params={"room_id": "-5"})
        assert response.status_code == 400
        assert response.json() == {"error": "room_id 必填且需为正整数"}

    def test_current_month_empty_returns_wrapper_with_empty_sessions(
        self, client, gift_module, isolated_db
    ):
        response = client.get("/gift/live_sessions", params={"room_id": 111111})
        assert response.status_code == 200
        assert response.json() == {
            "room_id": 111111,
            "month": gift_module.month_str(),
            "sessions": [],
        }

    def test_historical_month_falls_back_when_archive_table_missing(
        self, client, gift_module, isolated_db
    ):
        response = client.get(
            "/gift/live_sessions", params={"room_id": 111111, "month": "190001"}
        )
        assert response.status_code == 200
        assert response.json() == {
            "room_id": 111111,
            "month": "190001",
            "sessions": [],
        }


class TestGiftAttentionRoute:
    def test_missing_room_id_returns_400(self, client, gift_module, isolated_db):
        response = client.get("/gift/attention")
        assert response.status_code == 400
        assert response.json() == {"error": "room_id 必填且需为正整数"}

    def test_bad_room_id_returns_400(self, client, gift_module, isolated_db):
        response = client.get("/gift/attention", params={"room_id": "abc"})
        assert response.status_code == 400
        assert response.json() == {"error": "room_id 参数无效"}

    def test_bad_month_format_returns_400(self, client, gift_module, isolated_db):
        response = client.get(
            "/gift/attention", params={"room_id": 111111, "month": "not-a-month"}
        )
        assert response.status_code == 400
        assert response.json() == {"error": "month 参数无效，支持 YYYYMM 或 YYYY-MM"}

    def test_current_month_empty_returns_wrapper(self, client, gift_module, isolated_db):
        response = client.get("/gift/attention", params={"room_id": 111111})
        assert response.status_code == 200
        assert response.json() == {
            "room_id": 111111,
            "month": gift_module.month_str(),
            "attention": [],
        }

    def test_yyyy_dash_mm_normalises_to_yyyymm(self, client, gift_module, isolated_db):
        response = client.get("/gift/attention", params={"room_id": 111111, "month": "1999-05"})
        assert response.status_code == 200
        payload = response.json()
        assert payload["month"] == "199905"
        assert payload["attention"] == []


class TestGiftScRoute:
    def test_missing_room_id_returns_400_必填(self, client, gift_module, isolated_db):
        response = client.get("/gift/sc")
        assert response.status_code == 400
        assert response.json() == {"error": "room_id 参数必填"}

    def test_bad_room_id_returns_400_无效(self, client, gift_module, isolated_db):
        response = client.get("/gift/sc", params={"room_id": "abc"})
        assert response.status_code == 400
        assert response.json() == {"error": "room_id 参数无效"}

    def test_negative_room_id_returns_400_正整数(self, client, gift_module, isolated_db):
        response = client.get("/gift/sc", params={"room_id": "-1"})
        assert response.status_code == 400
        assert response.json() == {"error": "room_id 必须为正整数"}

    def test_bad_month_returns_400_格式不正确(self, client, gift_module, isolated_db):
        response = client.get("/gift/sc", params={"room_id": 111111, "month": "not-a-month"})
        assert response.status_code == 400
        assert response.json() == {"error": "month 格式不正确，应为 YYYYMM 或 YYYY-MM"}

    def test_current_month_empty_returns_wrapper_with_list_key(
        self, client, gift_module, isolated_db
    ):
        response = client.get("/gift/sc", params={"room_id": 111111})
        assert response.status_code == 200
        assert response.json() == {
            "room_id": 111111,
            "month": gift_module.month_str(),
            "list": [],
        }

    def test_historical_month_falls_back_when_archive_missing(self, client, gift_module, isolated_db):
        response = client.get(
            "/gift/sc", params={"room_id": 111111, "month": "190001"}
        )
        assert response.status_code == 200
        assert response.json() == {
            "room_id": 111111,
            "month": "190001",
            "list": [],
        }
