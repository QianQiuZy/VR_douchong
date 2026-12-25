"""Opt-in disposable MySQL 9.7.4 / Redis 8.0.5 tests; never use production env.

VR_CACHE_TEST_MYSQL_PORT and VR_CACHE_TEST_REDIS_PORT must point to explicitly
created loopback test containers. The database name is fixed to vr_cache_test.
"""

from __future__ import annotations

import datetime
import gzip
import json
import os
import subprocess
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal

import pytest
import redis
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from app import api_app, api_rate_limit, config, gift, runtime_state, whale_metrics
from app.api_cache import ApiCache
from app.api_cache_http import LIVE_SESSIONS_WITH_STATS_CACHE_PATH, CacheMiddleware
from app.api_cache_source import BudgetConnection, SnapshotReader
from app.api_cache_store import CacheStore, CacheUnavailable
from app.database import Base
from app.models import (
    Attention,
    LiveSession,
    LiveSession15mStats,
    RoomEntryLog,
    RoomInfo,
    RoomLiveStats,
    RoomStatsMonthly,
    SuperChatLog,
)
from app.repositories.tables import month_range, month_str


@pytest.fixture
def services(monkeypatch):
    mysql_port = os.getenv("VR_CACHE_TEST_MYSQL_PORT")
    redis_port = os.getenv("VR_CACHE_TEST_REDIS_PORT")
    if not mysql_port or not redis_port:
        pytest.skip(
            "requires explicitly provisioned disposable MySQL/Redis test containers"
        )
    if not mysql_port.isdigit() or not redis_port.isdigit():
        pytest.fail("test ports must be numeric loopback ports")
    engine = create_engine(
        f"mysql+pymysql://root:vr_cache_test@127.0.0.1:{int(mysql_port)}/vr_cache_test"
    )
    from conftest import _ORIG_CREATE_ALL, _ORIG_INSPECT

    with engine.connect() as connection:
        version = connection.scalar(text("SELECT VERSION()"))
        assert isinstance(version, str) and version.split("-", 1)[0] == "9.7.4"
    client = redis.Redis(host="127.0.0.1", port=int(redis_port), db=2)
    assert client.info("server")["redis_version"] == "8.0.5"
    # Fixed test database only; no global Redis flush and no production DSN.
    Base.metadata.drop_all(engine)
    _ORIG_CREATE_ALL(Base.metadata, engine)
    Session = sessionmaker(bind=engine)
    monkeypatch.setattr(gift, "Session", Session)
    monkeypatch.setattr(api_app, "engine", engine)
    monkeypatch.setattr(api_app, "inspect", _ORIG_INSPECT)
    monkeypatch.setattr(
        config,
        "DB_CONFIG",
        {
            "host": "127.0.0.1",
            "port": int(mysql_port),
            "user": "root",
            "password": "vr_cache_test",
            "db": "vr_cache_test",
        },
    )
    monkeypatch.setattr(
        whale_metrics,
        "_client",
        redis.Redis(host="127.0.0.1", port=int(redis_port), db=1),
    )
    prefix = "integration:api:" + uuid.uuid4().hex
    rate_client = redis.Redis(host="127.0.0.1", port=int(redis_port), db=5)
    monkeypatch.setattr(api_rate_limit, "limiter", api_rate_limit.ApiRateLimiter(rate_client, prefix))
    store = CacheStore(client, prefix=prefix)
    assert store.acquire()
    start_date, _ = month_range(month_str())
    start = datetime.datetime.combine(start_date, datetime.time.min)
    with Session.begin() as session:
        session.add_all(
            [
                RoomInfo(
                    room_id=111111, anchor_name="Integration Anchor", attention=12345
                ),
                RoomStatsMonthly(
                    room_id=111111,
                    month=month_str(),
                    gift=12.5,
                    payer_count=2,
                    danmaku_count=9,
                ),
                RoomStatsMonthly(room_id=111111, month="190001", gift=1.5),
                RoomLiveStats(
                    room_id=111111,
                    date=start_date,
                    duration=3600,
                    invalid_live_seconds=10800,
                    gift=12.5,
                    steel_coin_count=3,
                ),
                Attention(
                    room_id=111111,
                    date=start_date,
                    attention=12345,
                    guard_1=4,
                    fans_count=5,
                ),
                LiveSession(
                    id=1,
                    room_id=111111,
                    month=month_str(),
                    start_time=start,
                    gift=12.5,
                    payer_count=2,
                ),
                LiveSession15mStats(
                    room_id=111111,
                    month=month_str(),
                    session_id=1,
                    bucket_index=0,
                    start_time=start,
                    end_time=start + datetime.timedelta(minutes=15),
                    gift=12.5,
                ),
                SuperChatLog(
                    id=10,
                    room_id=111111,
                    uid=123,
                    uname="test",
                    price=30,
                    message="test SC",
                    send_time=start + datetime.timedelta(seconds=1),
                ),
            ]
        )
    monkeypatch.setitem(runtime_state.LAST_STATUS, 111111, 1)
    monkeypatch.setitem(runtime_state.CURRENT_SESSIONS, 111111, 1)
    monkeypatch.setitem(
        runtime_state.CONCURRENCY_CACHE,
        111111,
        {"session_id": 1, "samples": 2, "total": 30, "max": 20, "last": 20},
    )
    yield store, engine, Session, start
    store.release()
    # Exact prefix ownership; leave any other logical DBs and services untouched.
    for connection in (client, rate_client):
        owned = list(connection.scan_iter(match=store.key("*")))
        if owned:
            connection.delete(*owned)
        connection.close()
    Base.metadata.drop_all(engine)
    engine.dispose()


def test_mysql_redis_prewarm_matches_all_five_public_payloads_and_sql_budget(
    services, monkeypatch
):
    store, engine, Session, _start = services
    historical_start = datetime.datetime(1900, 1, 2)
    historical_end = historical_start + datetime.timedelta(minutes=15)
    with Session.begin() as sql:
        sql.add(LiveSession(
            id=2, room_id=111111, month="190001",
            start_time=historical_start, end_time=historical_end, danmaku_count=4,
        ))
        sql.add(LiveSession15mStats(
            session_id=2, bucket_index=0, room_id=111111, month="190001",
            start_time=historical_start, end_time=historical_end, danmaku_count=4,
        ))
    statements = []

    class ObservedConnection(BudgetConnection):
        def _execute_command(self, command, sql):
            result = super()._execute_command(command, sql)
            if command == 3:
                statements.append(time.monotonic())
            return result

    cache = ApiCache(
        store, lambda target, stop: SnapshotReader(target, stop, ObservedConnection)
    )
    cache.prewarm()
    paths = [
        "/gift",
        "/gift?light=1",
        "/gift?light=true",
        "/gift/by_month",
        "/gift/live_sessions?room_id=111111",
        "/gift/live_sessions?room_id=111111&stats_15m=1",
        "/gift/live_sessions?room_id=111111&month=190001&stats_15m=1",
        "/gift/attention?room_id=111111",
        "/gift/sc?room_id=111111",
        "/gift/by_month?month=190001",
        "/gift/sc?room_id=111111&month=190001",
    ]
    monkeypatch.setattr(config, "API_CACHE_ENABLED", False)
    with TestClient(api_app.app) as legacy:
        original = {}
        for path in paths:
            response = legacy.get(path)
            assert response.status_code == 200, path
            original[path] = response.json()
    app = FastAPI()
    app.router.routes.extend(api_app.app.router.routes)
    app.state.api_cache = cache
    app.add_middleware(CacheMiddleware, owner=app)
    app.add_middleware(api_rate_limit.RateLimitMiddleware)
    monkeypatch.setattr(config, "API_CACHE_ENABLED", True)
    monkeypatch.setattr(
        gift, "Session", lambda: pytest.fail("cache HTTP reads must have zero SQL")
    )
    before = len(statements)
    with TestClient(app, client=("203.0.113.1", 123)) as client:
        for path, expected in original.items():
            response = client.get(path)
            assert response.status_code == 200, path
            assert response.json() == expected, path
    room = next(row for row in original["/gift"] if row["room_id"] == 111111)
    assert (room["live_duration"], room["effective_days"]) == ("04:00:00", 0)
    assert room["danmaku"]["total"] == 9
    hot_history = original["/gift/live_sessions?room_id=111111&month=190001&stats_15m=1"]["sessions"]
    assert len(hot_history) == 1 and hot_history[0]["danmaku"]["total"] == 4
    assert hot_history[0]["stats_15m"][0]["danmaku"]["total"] == 4
    assert len(statements) == before
    assert (
        max(
            sum(0 <= stamp - earlier < 1 for earlier in statements)
            for stamp in statements
        )
        <= 9
    )
    assert engine.pool.checkedout() == 0
    cache.reader.close()


def test_real_incremental_sc_catches_lower_id_late_commit_and_closed_bucket_update(
    services, monkeypatch,
):
    store, _engine, Session, start = services
    reader = SnapshotReader(store, threading.Event())
    reader.current(discover=True)
    original_sc = reader.sc[10]
    reader.current(discover=True)
    assert reader.sc[10] is original_sc
    with Session.begin() as session:
        session.add(
            SuperChatLog(
                id=5,
                room_id=111111,
                uid=456,
                uname="late",
                price=30,
                message="lower ID commits later",
                send_time=start,
            )
        )
        row = session.get(LiveSession, 1)
        row.end_time = start + datetime.timedelta(hours=1)
    updated = reader.current()
    assert {row["id"] for row in updated.tables["super_chat_log"]} == {5, 10}
    assert reader.sc[10] is original_sc
    with Session.begin() as session:
        session.get(LiveSession15mStats, (1, 0)).normal_danmaku_count = 42
        session.get(SuperChatLog, 10).message = "corrected without changing count or ID"

    def fail_after_sc(*_args):
        raise RuntimeError("entry read failed")

    committed = reader.sc_revisions
    with monkeypatch.context() as patch:
        patch.setattr(reader, "read_entries", fail_after_sc)
        with pytest.raises(RuntimeError, match="entry read failed"):
            reader.current()
    assert reader.sc[10] is original_sc and reader.sc_revisions is committed
    updated = reader.current()
    assert updated.tables["live_session_15m_stats"][0].normal_danmaku_count == 42
    assert reader.sc[10] is not original_sc and original_sc["message"] == "test SC"
    assert (
        next(
            row["message"]
            for row in updated.tables["super_chat_log"]
            if row["id"] == 10
        )
        == "corrected without changing count or ID"
    )
    reader.close()


def test_real_annual_cache_totals_and_history_changes_add_no_http_sql(services, monkeypatch):
    from app.repositories import monthly

    store, _engine, Session, _start = services
    monkeypatch.setattr(monthly, "Session", Session)
    monkeypatch.setattr(config, "API_CACHE_ENABLED", True)
    with Session.begin() as session:
        session.add_all([
            RoomStatsMonthly(room_id=111111, month="200101", gift=10.1, danmaku_count=10),
            RoomStatsMonthly(room_id=111111, month="200102", gift=20.2, danmaku_count=20),
            RoomLiveStats(room_id=111111, date=datetime.date(2001, 1, 1), duration=3600, invalid_live_seconds=7200),
            RoomLiveStats(room_id=111111, date=datetime.date(2001, 2, 1), duration=10800),
        ])
    statements = []
    history_reads = []

    class Connection(BudgetConnection):
        def _execute_command(self, command, sql):
            result = super()._execute_command(command, sql)
            if command == 3:
                statements.append(time.monotonic())
            return result

    class Reader(SnapshotReader):
        def history(self, month):
            history_reads.append(month)
            return super().history(month)

    cache = ApiCache(store, lambda target, stop: Reader(target, stop, Connection))
    monkeypatch.setattr(api_app.app.state, "api_cache", cache, raising=False)
    app = FastAPI()
    app.router.routes.extend(api_app.app.router.routes)
    app.state.api_cache = cache
    app.add_middleware(CacheMiddleware, owner=app)
    app.add_middleware(api_rate_limit.RateLimitMiddleware)
    try:
        cache.prewarm()
        history_reads.clear()
        before = len(statements)
        monkeypatch.setattr(gift, "Session", lambda: pytest.fail("annual HTTP cannot read MySQL"))
        with TestClient(app, client=("203.0.113.27", 123)) as client:
            result = client.get("/gift/by_month?year=2001")
            assert result.status_code == 200
            row = next(row for row in result.json() if row["room_id"] == 111111)
            assert row["gift"] == 30.3 and row["live_duration"] == "06:00:00"
            assert row["effective_days"] == 1
            assert row["payer_count"] is row["steel_coin_count"] is None
            assert {"danmaku", "whale_dependency", "danmaku_user_count", "danmaku_dependency"}.isdisjoint(row)
            assert row["year"] == "2001" and "month" not in row
            assert len(statements) == before
            cache.refresh_hot()
            assert history_reads == []
            monthly.add_room_stats_amounts(RoomStatsMonthly, 111111, "200101", gift=5)
            cache.last_history_check -= 301
            cache.cycle()
            assert history_reads == ["200101"]
            before = len(statements)
            row = next(row for row in client.get("/gift/by_month?year=2001").json() if row["room_id"] == 111111)
            assert row["gift"] == 35.3 and len(statements) == before
        assert max(sum(0 <= stamp - earlier < 1 for earlier in statements) for stamp in statements) <= 9
    finally:
        cache.reader.close()


def test_daily_attention_keeps_missing_value_and_archives_true_zero(services, monkeypatch):
    from conftest import _ORIG_INSPECT
    from app import archive_service, database
    from app.repositories import info, tables

    _store, engine, session_factory, _start = services
    for module in (archive_service, database, tables):
        monkeypatch.setattr(module, "engine", engine)
        monkeypatch.setattr(module, "inspect", _ORIG_INSPECT)
    monkeypatch.setattr(info, "Session", session_factory)
    day = datetime.date(2001, 3, 1)
    archive = "attention_200103"

    with engine.begin() as connection:
        connection.execute(text(f"DROP TABLE IF EXISTS `{archive}`"))
        connection.execute(text("ALTER TABLE attention MODIFY COLUMN attention INT NOT NULL DEFAULT 0"))
        connection.execute(text(f"CREATE TABLE `{archive}` LIKE attention"))
        connection.execute(text(
            f"INSERT INTO `{archive}` (room_id, date, attention, guard_1, guard_2, guard_3, fans_count) "
            "VALUES (30, :day, 456, 0, 0, 0, 0)"
        ), {"day": day})
    try:
        database.ensure_runtime_schema()
        for room_id in (10, 20, 30):
            Attention.upsert_daily_guards(room_id, day, (1, 2, 3))
        Attention.upsert_daily_fans(10, day, 17)
        Attention.upsert_daily(20, day, 0)
        Attention.upsert_daily_fans(20, day, 18)
        with engine.connect() as connection:
            assert connection.execute(text(
                "SELECT room_id, attention, fans_count FROM attention WHERE date=:day ORDER BY room_id"
            ), {"day": day}).all() == [(10, None, 17), (20, 0, 18), (30, None, 0)]

        assert archive_service.archive_attention("200103") == 3
        with engine.connect() as connection:
            assert connection.execute(text(
                f"SELECT room_id, attention, fans_count FROM `{archive}` ORDER BY room_id"
            )).all() == [(10, None, 17), (20, 0, 18), (30, 456, 0)]
            assert connection.scalar(text("SELECT COUNT(*) FROM attention WHERE date=:day"), {"day": day}) == 0
    finally:
        with engine.begin() as connection:
            connection.execute(text(f"DROP TABLE IF EXISTS `{archive}`"))


def test_whale_archive_upsert_preserves_monthly_amounts_and_updates_ratios(services, monkeypatch):
    from app import whale_archive

    _, engine, _, _ = services
    monkeypatch.setattr(whale_archive, "engine", engine)
    monthly = text(
        "SELECT gift, payer_count, whale_top1_amount, whale_top1_ratio, "
        "whale_status, whale_calculated_at FROM room_stats_monthly "
        "WHERE room_id=:room_id AND month='190001'"
    )
    paid = whale_metrics.calculate_whale_metrics({7: 40}, 100, 60)
    empty = whale_metrics.calculate_whale_metrics({}, 0, 0)
    whale_archive._persist_metrics(222222, "190001", paid)
    whale_archive._persist_metrics(111111, "190001", paid)
    with engine.connect() as connection:
        inserted = connection.execute(monthly, {"room_id": 222222}).one()
        updated = connection.execute(monthly, {"room_id": 111111}).one()
        assert inserted[:5] == (0, 0, 40, Decimal("0.4"), "archived")
        assert updated[:5] == (1.5, 0, 40, Decimal("0.4"), "archived")
        assert inserted.whale_calculated_at is not None
        assert updated.whale_calculated_at is not None

    whale_archive._persist_metrics(111111, "190001", empty)
    with engine.connect() as connection:
        updated = connection.execute(monthly, {"room_id": 111111}).one()
        assert updated[:5] == (1.5, 0, 40, Decimal("0.4"), "archived")


@pytest.fixture
def crossmonth_sessions(services, monkeypatch):
    from conftest import _ORIG_INSPECT
    from app import archive_service
    from app.repositories import live_session_snapshots, live_sessions, session_15m, tables

    store, engine, Session, _start = services
    for module in (archive_service, live_sessions, live_session_snapshots, session_15m):
        monkeypatch.setattr(module, "Session", Session)
    for module in (archive_service, tables):
        monkeypatch.setattr(module, "engine", engine)
        monkeypatch.setattr(module, "inspect", _ORIG_INSPECT)
    monkeypatch.setattr(session_15m, "inspect", _ORIG_INSPECT)
    monkeypatch.setattr(config, "API_CACHE_ENABLED", True)
    cache = ApiCache(store)
    monkeypatch.setattr(api_app.app.state, "api_cache", cache, raising=False)
    with Session.begin() as session:
        session.add(RoomStatsMonthly(room_id=111111, month="200101", gift=10))
        for ident, title, end, gift_amount in (
            (11, "archived", datetime.datetime(2001, 1, 31, 23, 0), 1),
            (12, "cross-month", None, 9),
        ):
            start = datetime.datetime(2001, 1, 31, 22, 0 if ident == 11 else 30)
            session.add(LiveSession(
                id=ident, room_id=111111, month="200101", start_time=start,
                end_time=end, title=title, gift=gift_amount, normal_danmaku_count=42,
            ))
            session.add(LiveSession15mStats(
                session_id=ident, bucket_index=0, room_id=111111, month="200101",
                start_time=start, end_time=start + datetime.timedelta(minutes=15),
                gift=gift_amount, normal_danmaku_count=42,
            ))
    yield cache, engine, Session
    cache.reader.close()
    with engine.begin() as connection:
        for prefix in ("live_session", "live_session_15m_stats"):
            connection.execute(text(f"DROP TABLE IF EXISTS `{prefix}_200101`"))


def test_real_crossmonth_session_stays_cached_before_and_after_late_archive(crossmonth_sessions):
    from app import archive_service
    from app.repositories import live_session_snapshots, live_sessions

    cache, engine, _Session = crossmonth_sessions
    # Another session is already archived while the cross-month stream stays hot.
    assert archive_service.archive_live_session("200101", session_ids=(11,)) == 1
    cache.prewarm()

    def payload():
        body = cache.store.read("200101", LIVE_SESSIONS_WITH_STATS_CACHE_PATH, 111111)
        return json.loads(gzip.decompress(body))

    rows = payload()["sessions"]
    assert {row["title"] for row in rows} == {"archived", "cross-month"}
    live = next(row for row in rows if row["title"] == "cross-month")
    assert live["end_time"] is None and live["stats_15m"][0]["danmaku"]["normal"] == 42
    end = datetime.datetime(2001, 2, 1, 0, 30)
    live_sessions.close_session_by_id(LiveSession, 12, end)
    live_session_snapshots.update_end_counts(LiveSession, 12, guard_1=7)
    cache.last_history_check -= 301
    cache.cycle()
    before_archive = payload()
    ended = next(row for row in before_archive["sessions"] if row["title"] == "cross-month")
    assert ended["end_time"] == "2001-02-01 00:30:00" and ended["end_guard_1"] == 7
    previous = cache.store.client.get(cache.store.key("month:200101"))
    assert archive_service.archive_live_session("200101", session_ids=(12,)) == 1
    assert cache.store.client.smembers(cache.store.key("dirty-months")) == {b"200101"}
    with engine.connect() as connection:
        assert connection.scalar(text("SELECT COUNT(*) FROM live_session WHERE month='200101'")) == 0
        assert connection.scalar(text("SELECT COUNT(*) FROM live_session_15m_stats WHERE month='200101'")) == 0
    cache.last_history_check -= 301
    cache.cycle()
    assert payload() == before_archive
    assert cache.store.client.get(cache.store.key("month:200101")) != previous
    assert not cache.store.client.smembers(cache.store.key("dirty-months"))


def test_historical_payment_attachment_refreshes_after_lost_commit_reply(crossmonth_sessions, monkeypatch):
    import asyncio
    from dataclasses import replace

    from sqlalchemy import event as sql_event
    from sqlalchemy.exc import OperationalError

    from app import DanmakuBucketTarget, api_cache, archive_service, payment_writer
    from app.models import PaymentReceipt
    from app.repositories import payments

    cache, engine, factory = crossmonth_sessions
    store = cache.store
    monkeypatch.setattr(payments, "Session", factory)
    monkeypatch.setattr(api_cache, "_pending_history", set())
    room, sid, session_month, event_month = 111111, 12, "200101", "200102"
    bucket_start = datetime.datetime(2001, 2, 1)
    at = bucket_start + datetime.timedelta(minutes=1)
    bucket_end = bucket_start + datetime.timedelta(minutes=15)
    target = DanmakuBucketTarget(sid, room, session_month, 6, bucket_start, bucket_end)
    with factory.begin() as db:
        db.get(LiveSession, sid).end_time = bucket_end
        db.add(LiveSession15mStats(
            session_id=sid, bucket_index=target.bucket_index, room_id=room, month=session_month,
            start_time=bucket_start, end_time=bucket_end,
        ))

    def cached_gifts():
        body = store.read(session_month, LIVE_SESSIONS_WITH_STATS_CACHE_PATH, room)
        sessions = json.loads(gzip.decompress(body))["sessions"]
        session = next(row for row in sessions if row["title"] == "cross-month")
        bucket = next(row for row in session["stats_15m"] if row["bucket_index"] == target.bucket_index)
        return session["gift"], bucket["gift"]

    lost_reply = False
    payment = payments.Payment.create(room, at, 101, "gift", 1500, ("gift:late-attachment",))
    attachment = replace(payment, target=target)

    def lose_reply(_session):
        nonlocal lost_reply
        with factory() as db:
            assert db.get(PaymentReceipt, payment.token).attached == 1
        assert cached_gifts() == (9, 0)
        assert not api_cache._pending_history
        lost_reply = True
        raise OperationalError("commit", {}, RuntimeError("commit reply lost"))

    async def retry_amount():
        worker = payment_writer.PaymentWriter(workers=1)
        try:
            return await asyncio.wait_for(worker._commit_amount(attachment), timeout=5)
        finally:
            await worker.close()

    try:
        assert payments.commit_payment(payment) == (True, True)
        assert archive_service.archive_live_session(session_month, session_ids=(sid,)) == 1
        cache.prewarm()
        assert cached_gifts() == (9, 0)
        duplicate = replace(attachment, token=uuid.uuid4().hex)
        assert payments.commit_payment(duplicate) == (False, False)
        assert not api_cache._pending_history

        # Lose the reply after MySQL commits while only the amount worker runs.
        sql_event.listen(factory, "after_commit", lose_reply, once=True)
        assert asyncio.run(retry_amount()) == (True, True)
        assert lost_reply
        assert api_cache._pending_history == {session_month, event_month}
        cache.last_history_check = float("-inf")
        cache.cycle()
        cache.cycle()
        assert not store.client.smembers(store.key("dirty-months"))
        assert cached_gifts() == (10.5, 1.5)

        with factory() as db:
            receipt = db.get(PaymentReceipt, payment.token)
            assert (receipt.attached, receipt.metrics_pending, receipt.attachment_metrics_pending) == (1, 1, 1)
            assert db.get(RoomStatsMonthly, (room, event_month)).gift == Decimal("1.5")
            daily_gift = db.scalar(text(
                "SELECT gift FROM room_live_stats_200102 WHERE room_id=:room AND date=:day"
            ), {"room": room, "day": at.date()})
            assert daily_gift == Decimal("1.5")
    finally:
        with engine.begin() as db:
            db.execute(text("DROP TABLE IF EXISTS room_live_stats_200102"))


@pytest.mark.parametrize("archive_parent", [False, True])
def test_real_late_danmaku_updates_archived_bucket_without_shadowing_totals(
    crossmonth_sessions, archive_parent,
):
    from app import DanmakuBucketTarget, DanmakuCounts, archive_service

    cache, engine, _session_factory = crossmonth_sessions
    with engine.begin() as connection:
        connection.execute(text(
            "UPDATE live_session_15m_stats SET guard=3, payer_count=4, danmaku_count=100, emoticon_danmaku_count=10 "
            "WHERE session_id=11 AND bucket_index=0"
        ))
    archive = archive_service.archive_live_session if archive_parent else archive_service.archive_live_session_15m_stats
    assert archive("200101", session_ids=(11,)) == 1
    cache.prewarm()
    start = datetime.datetime(2001, 1, 31, 22)
    target = DanmakuBucketTarget(
        session_id=11, room_id=111111, month="200101", bucket_index=0,
        start_time=start, end_time=start + datetime.timedelta(minutes=15),
    )
    assert LiveSession15mStats.add_danmaku_counts(target, DanmakuCounts(total=2, normal=2, emoticon=1))
    assert LiveSession15mStats.add_danmaku_counts(target, DanmakuCounts(total=3, normal=3))
    # A full stats replay replaces metrics but must not reset archived danmaku.
    assert LiveSession15mStats.upsert(
        session_id=11, room_id=111111, month="200101", bucket_index=0,
        start_time=start, end_time=target.end_time, gift=6, guard=3, super_chat=0,
        blind_box_count=0, blind_box_profit=0, danmaku_count=0,
        captain_danmaku_count=0, admiral_danmaku_count=0, governor_danmaku_count=0,
        normal_danmaku_count=0, avg_concurrency=None, max_concurrency=None,
        sample_count=0, payer_count=4,
    )
    if not archive_parent:
        # The parent can finish archiving without recreating or losing its bucket.
        assert archive_service.archive_live_session("200101", session_ids=(11,)) == 1
    with engine.connect() as connection:
        assert connection.scalar(text("SELECT COUNT(*) FROM live_session_15m_stats WHERE session_id=11")) == 0
        stored = connection.execute(text(
            "SELECT gift, guard, payer_count, danmaku_count, normal_danmaku_count "
            "FROM live_session_15m_stats_200101 WHERE session_id=11 AND bucket_index=0"
        )).one()
        assert tuple(stored) == (6, 3, 4, 105, 47)
    cache.last_history_check -= 301
    cache.cycle()
    body = cache.store.read("200101", LIVE_SESSIONS_WITH_STATS_CACHE_PATH, 111111)
    payload = json.loads(gzip.decompress(body))
    bucket = next(row for row in payload["sessions"] if row["title"] == "archived")["stats_15m"][0]
    danmaku = bucket["danmaku"]
    assert (bucket["gift"], bucket["guard"], danmaku["total"], danmaku["normal"]) == (6, 3, 105, 47)
    assert danmaku["emoticon"] == 11


@pytest.mark.parametrize(("prior_total", "expected"), [(5, None), (0, 2)])
def test_danmaku_flush_with_pre_upgrade_totals(crossmonth_sessions, monkeypatch, prior_total, expected):
    from app import DanmakuBucketTarget, DanmakuCounts
    from app.repositories import monthly

    _, _, factory = crossmonth_sessions
    monkeypatch.setattr(monthly, "Session", factory)
    month = "200101"
    rid = 111111
    sid = 12
    keys = [(RoomStatsMonthly, (rid, month)), (LiveSession, sid), (LiveSession15mStats, (sid, 0))]
    with factory.begin() as sql:
        for model, key in keys:
            row = sql.get(model, key)
            row.danmaku_count = prior_total
            row.emoticon_danmaku_count = None
        bucket = sql.get(LiveSession15mStats, (sid, 0))
        target = DanmakuBucketTarget(sid, rid, month, 0, bucket.start_time, bucket.end_time)
    for counts in (DanmakuCounts(total=3, emoticon=2, normal=3), DanmakuCounts(total=1, captain=1)):
        assert RoomStatsMonthly.add_danmaku_counts(rid, month, counts)
        assert LiveSession.add_danmaku_by_id(sid, counts)
        assert LiveSession15mStats.add_danmaku_counts(target, counts)
    with factory() as sql:
        for model, key in keys:
            row = sql.get(model, key)
            assert row.danmaku_count == prior_total + 4
            assert row.emoticon_danmaku_count == expected


def test_real_late_bucket_writer_serializes_with_archive_copy_delete(crossmonth_sessions):
    from sqlalchemy import event

    from app import DanmakuBucketTarget, DanmakuCounts, archive_service

    _cache, engine, _session_factory = crossmonth_sessions
    copying = threading.Event()
    writing = threading.Event()
    allow_delete = threading.Event()

    def gate(_conn, _cursor, statement, _parameters, _context, _executemany):
        if statement.startswith("DELETE stats FROM `live_session_15m_stats`"):
            copying.set()
            assert allow_delete.wait(5)
        elif statement.startswith("SELECT id FROM live_session WHERE id = "):
            writing.set()

    start = datetime.datetime(2001, 1, 31, 22)
    target = DanmakuBucketTarget(
        session_id=11, room_id=111111, month="200101", bucket_index=0,
        start_time=start, end_time=start + datetime.timedelta(minutes=15),
    )
    event.listen(engine, "before_cursor_execute", gate)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            archive = pool.submit(archive_service.archive_live_session_15m_stats, "200101", session_ids=(11,))
            try:
                assert copying.wait(5)
                writer = pool.submit(LiveSession15mStats.add_danmaku_counts, target, DanmakuCounts(total=9, normal=9))
                assert writing.wait(5)
                assert not writer.done()
            finally:
                allow_delete.set()
            assert archive.result(timeout=5) == 1
            assert writer.result(timeout=5)
    finally:
        event.remove(engine, "before_cursor_execute", gate)
    with engine.connect() as connection:
        assert connection.scalar(text("SELECT COUNT(*) FROM live_session_15m_stats WHERE session_id=11")) == 0
        assert connection.scalar(text(
            "SELECT normal_danmaku_count FROM live_session_15m_stats_200101 WHERE session_id=11 AND bucket_index=0"
        )) == 51


@pytest.mark.parametrize("bucket_gift", [0, 1])
def test_real_archive_keeps_parent_corrections_and_identical_duplicate_buckets(
    crossmonth_sessions, bucket_gift,
):
    from app import archive_service

    _cache, engine, _session_factory = crossmonth_sessions
    with engine.begin() as connection:
        connection.execute(text("UPDATE live_session_15m_stats SET gift=:gift WHERE session_id=11"), {"gift": bucket_gift})
        for prefix, identity in (("live_session", "id"), ("live_session_15m_stats", "session_id")):
            archive = prefix + "_200101"
            connection.execute(text(f"CREATE TABLE `{archive}` LIKE `{prefix}`"))
            connection.execute(text(f"INSERT INTO `{archive}` SELECT * FROM `{prefix}` WHERE `{identity}`=11"))
        for table in ("live_session", "live_session_200101"):
            connection.execute(text(f"ALTER TABLE `{table}` MODIFY avg_concurrency DECIMAL(20,4) NULL"))
        connection.execute(text("UPDATE live_session SET gift=9, avg_concurrency=123.125 WHERE id=11"))
    assert archive_service.archive_live_session("200101", session_ids=(11,)) == 1
    with engine.connect() as connection:
        for prefix, identity in (("live_session", "id"), ("live_session_15m_stats", "session_id")):
            assert connection.scalar(text(f"SELECT COUNT(*) FROM `{prefix}` WHERE `{identity}`=11")) == 0
            expected = 9 if prefix == "live_session" else bucket_gift
            assert connection.scalar(text(f"SELECT gift FROM `{prefix}_200101` WHERE `{identity}`=11")) == expected
        assert connection.scalar(text("SELECT avg_concurrency FROM live_session_200101 WHERE id=11")) == Decimal("123.13")


@pytest.mark.parametrize("conflict", ["legacy_stub", "full_correction", "null_optional"])
def test_real_archive_preserves_both_copies_of_ambiguous_existing_buckets(
    crossmonth_sessions, monkeypatch, caplog, conflict,
):
    from app import DanmakuBucketTarget, DanmakuCounts, archive_service
    from app.repositories import session_15m

    _cache, engine, _session_factory = crossmonth_sessions
    with engine.begin() as connection:
        connection.execute(text(
            "UPDATE live_session_15m_stats SET gift=100, guard=30, payer_count=4, "
            "danmaku_count=100 WHERE session_id=11 AND bucket_index=0"
        ))
    assert archive_service.archive_live_session_15m_stats("200101", session_ids=(11,)) == 1
    if conflict == "legacy_stub":
        start = datetime.datetime(2001, 1, 31, 22)
        target = DanmakuBucketTarget(11, 111111, "200101", 0, start, start + datetime.timedelta(minutes=15))
        # Exercise the old writer's INSERT path: no lookup of an archived bucket.
        with monkeypatch.context() as old_writer:
            old_writer.setattr(session_15m, "_find_archived_bucket", lambda *_args: None)
            assert LiveSession15mStats.add_danmaku_counts(target, DanmakuCounts(total=2, normal=2))
    else:
        with engine.begin() as connection:
            connection.execute(text(
                "INSERT INTO live_session_15m_stats SELECT * FROM live_session_15m_stats_200101"
            ))
            column, value = ("gift", 9) if conflict == "full_correction" else ("avg_concurrency", 0)
            connection.execute(text(
                f"UPDATE live_session_15m_stats SET `{column}`=:value WHERE session_id=11"
            ), {"value": value})
    # A conflict must also preserve other eligible rows in this month's batch.
    with engine.begin() as connection:
        connection.execute(text("UPDATE live_session SET end_time='2001-01-31 23:00:00' WHERE id=12"))

    def saved_rows():
        with engine.connect() as connection:
            return {
                table: [dict(row) for row in connection.execute(text(
                    f"SELECT * FROM `{table}` ORDER BY 1, 2"
                )).mappings()]
                for table in ("live_session", "live_session_15m_stats", "live_session_15m_stats_200101")
            }

    before = saved_rows()
    for _ in range(2):
        assert archive_service.archive_live_session("200101") == 0
        assert saved_rows() == before
    assert "保留两侧并暂缓本月归档" in caplog.text


@pytest.mark.parametrize("archive_parent", [False, True])
@pytest.mark.parametrize("legacy_columns", [False, True])
def test_real_readonly_overlap_audit_includes_orphan_hot_buckets(
    crossmonth_sessions, monkeypatch, archive_parent, legacy_columns,
):
    from app import DanmakuBucketTarget, DanmakuCounts, archive_service
    from app.repositories import session_15m

    _cache, engine, _session_factory = crossmonth_sessions
    archive = archive_service.archive_live_session if archive_parent else archive_service.archive_live_session_15m_stats
    assert archive("200101", session_ids=(11,)) == 1
    if legacy_columns:
        with engine.begin() as connection:
            connection.execute(text(
                "ALTER TABLE live_session_15m_stats_200101 DROP COLUMN payer_count, DROP COLUMN danmaku_count"
            ))
    start = datetime.datetime(2001, 1, 31, 22)
    target = DanmakuBucketTarget(11, 111111, "200101", 0, start, start + datetime.timedelta(minutes=15))
    with monkeypatch.context() as old_writer:
        old_writer.setattr(session_15m, "_find_archived_bucket", lambda *_args: None)
        assert LiveSession15mStats.add_danmaku_counts(target, DanmakuCounts(total=2, normal=2))
    generator = (config.PROJECT_ROOT / "scripts/audit_session_bucket_overlaps.sql").read_text(encoding="utf-8")
    with engine.connect() as connection:
        connection.exec_driver_sql("START TRANSACTION READ ONLY")
        queries = list(connection.execute(text(generator)).scalars())
        assert len(queries) == 1
        rows = list(connection.execute(text(queries[0])).mappings())
        assert len(rows) == 1
        row = rows[0]
        assert (row["session_id"], row["bucket_index"]) == (11, 0)
        assert row["hot_gift"] == 0 and row["archived_gift"] == 1
        assert (row["hot_parent_end_time"] is None) == archive_parent
        assert (row["archived_payer_count"] is None) == legacy_columns
        assert (row["archived_danmaku_count"] is None) == legacy_columns
        connection.rollback()


def test_real_session_merge_tolerates_legacy_columns_and_deduplicates_hot_corrections(crossmonth_sessions):
    from conftest import _ORIG_INSPECT

    cache, engine, _Session = crossmonth_sessions
    # Populate discovery first, then create archives with older column sets.
    cache.reader.current(discover=True)
    with engine.begin() as connection:
        for prefix, identity in (("live_session", "id"), ("live_session_15m_stats", "session_id")):
            archive = prefix + "_200101"
            connection.execute(text(f"CREATE TABLE `{archive}` LIKE `{prefix}`"))
            connection.execute(text(f"INSERT INTO `{archive}` SELECT * FROM `{prefix}` WHERE month='200101'"))
            connection.execute(text(f"DELETE FROM `{prefix}` WHERE `{identity}`=11"))
            connection.execute(text(f"UPDATE `{archive}` SET gift=1 WHERE `{identity}`=12"))
            connection.execute(text(f"ALTER TABLE `{archive}` DROP COLUMN normal_danmaku_count"))
        archive = "live_session_15m_stats_200101"
        columns = [column["name"] for column in _ORIG_INSPECT(engine).get_columns(archive)]
        names = ", ".join(f"`{column}`" for column in columns)
        expressions = ", ".join("1" if column == "bucket_index" else f"`{column}`" for column in columns)
        connection.execute(text(
            f"INSERT INTO `{archive}` ({names}) SELECT {expressions} FROM `{archive}` "
            "WHERE session_id=12 AND bucket_index=0"
        ))
    cache.prewarm()
    body = cache.store.read("200101", LIVE_SESSIONS_WITH_STATS_CACHE_PATH, 111111)
    rows = json.loads(gzip.decompress(body))["sessions"]
    assert len(rows) == 2
    old = next(row for row in rows if row["title"] == "archived")
    hot = next(row for row in rows if row["title"] == "cross-month")
    assert old["danmaku"]["normal"] is None
    assert old["stats_15m"][0]["danmaku"]["normal"] is None
    assert hot["gift"] == 9 and hot["danmaku"]["normal"] == 42
    assert [bucket["bucket_index"] for bucket in hot["stats_15m"]] == [0, 1]
    assert hot["stats_15m"][0]["gift"] == 9
    assert hot["stats_15m"][0]["danmaku"]["normal"] == 42


@pytest.mark.parametrize("prefix", ["live_session", "live_session_15m_stats"])
@pytest.mark.parametrize("create_during_read", [False, True])
def test_real_session_copy_delete_committing_during_read_has_no_gap_or_duplicates(
    crossmonth_sessions, monkeypatch, prefix, create_during_read
):
    cache, engine, _Session = crossmonth_sessions
    reader = cache.reader
    archive = prefix + "_200101"
    if not create_during_read:
        with engine.begin() as connection:
            connection.execute(text(f"CREATE TABLE `{archive}` LIKE `{prefix}`"))
    original = reader.query
    moved = []

    def query(sql, params=None):
        rows = original(sql, params)
        # For buckets, move the rows after column discovery, before the stream
        # opens. The parent read has already pinned the consistent read view.
        at_boundary = (
            sql == "SELECT * FROM `live_session` WHERE month=%s" if prefix == "live_session"
            else "information_schema.COLUMNS" in sql and params[-1] == archive
        )
        if at_boundary and not moved:
            with engine.begin() as connection:
                if create_during_read:
                    connection.execute(text(f"CREATE TABLE `{archive}` LIKE `{prefix}`"))
                connection.execute(text(f"INSERT INTO `{archive}` SELECT * FROM `{prefix}` WHERE month='200101'"))
                connection.execute(text(f"DELETE FROM `{prefix}` WHERE month='200101'"))
            moved.append(True)
        return rows

    monkeypatch.setattr(reader, "query", query)
    def check_snapshot():
        snapshot = reader.history("200101")
        assert {row["id"] for row in snapshot.tables["live_session"]} == {11, 12}
        body = snapshot.details[111111][LIVE_SESSIONS_WITH_STATS_CACHE_PATH]
        sessions = json.loads(gzip.decompress(body))["sessions"]
        assert [(row["title"], [bucket["gift"] for bucket in row["stats_15m"]]) for row in sessions] == [
            ("archived", [1]), ("cross-month", [9]),
        ]

    check_snapshot()
    assert moved == [True]
    # The next snapshot sees the committed rows on the archive side as well.
    check_snapshot()


def test_real_db2_history_changes_skip_unchanged_months_and_keep_concurrent_write(
    services, monkeypatch
):
    from conftest import _ORIG_INSPECT
    from app.repositories import super_chat, tables

    store, engine, Session, _start = services
    monkeypatch.setattr(super_chat, "Session", Session)
    monkeypatch.setattr(tables, "engine", engine)
    monkeypatch.setattr(tables, "inspect", _ORIG_INSPECT)
    monkeypatch.setattr(config, "API_CACHE_ENABLED", True)
    cache = ApiCache(store)
    monkeypatch.setattr(api_app.app.state, "api_cache", cache, raising=False)
    archive = "super_chat_log_200101"
    with Session.begin() as session:
        session.add_all([
            RoomStatsMonthly(room_id=111111, month="200101", gift=0),
            RoomStatsMonthly(room_id=111111, month="200102", gift=0),
        ])
    calls = []
    original = cache.reader.history
    concurrent = [False]

    def write(message):
        super_chat.log_super_chat(
            SuperChatLog, 111111, "test", 123, 30, message,
            datetime.datetime(2001, 1, 2),
        )

    def observed(month):
        calls.append(month)
        value = original(month)
        if concurrent[0]:
            concurrent[0] = False
            write("concurrent")
        return value

    try:
        cache.prewarm()
        monkeypatch.setattr(cache.reader, "history", observed)
        # An elapsed five-minute interval with no changes reads no history.
        cache.last_history_check -= 301
        cache.cycle()
        assert calls == []
        write("first")
        assert store.client.smembers(store.key("dirty-months")) == {b"200101"}
        assert store.client.zscore(store.key("history-changed-at"), "200101")
        assert store.client.connection_pool.connection_kwargs["db"] == 2
        concurrent[0] = True
        cache.last_history_check -= 301
        cache.cycle()
        assert calls == ["200101"]
        assert store.client.smembers(store.key("dirty-months")) == {b"200101"}
        cache.last_history_check -= 301
        cache.cycle()
        assert calls == ["200101", "200101"]
        assert not store.client.smembers(store.key("dirty-months"))
        payload = json.loads(gzip.decompress(store.read("200101", "/gift/sc", 111111)))
        assert {row["message"] for row in payload["list"]} == {"first", "concurrent"}
        cache.last_history_check -= 301
        cache.cycle()
        assert calls == ["200101", "200101"]
    finally:
        cache.reader.close()
        with engine.begin() as connection:
            connection.execute(text(f"DROP TABLE IF EXISTS `{archive}`"))


def test_sc_archive_preserves_collisions_and_history_across_retries(services, monkeypatch, caplog):
    from sqlalchemy import event
    from sqlalchemy.exc import SQLAlchemyError

    from conftest import _ORIG_INSPECT
    from app import archive_service
    from app.repositories import super_chat, tables

    store, engine, Session, _ = services
    monkeypatch.setattr(archive_service, "engine", engine)
    monkeypatch.setattr(archive_service, "Session", Session)
    monkeypatch.setattr(super_chat, "Session", Session)
    monkeypatch.setattr(tables, "engine", engine)
    monkeypatch.setattr(tables, "inspect", _ORIG_INSPECT)
    month = "200103"
    archive = tables.sc_log_table_name(month)
    when = datetime.datetime(2001, 3, 2)
    room = 111111
    fields = dict(room_id=room, uid=7, uname="Alice", price=30, send_time=when)
    cache = ApiCache(store)
    try:
        # Late writes allocate their own IDs in the monthly table.
        for message in ("CAFÉ", "same", "name"):
            SuperChatLog.log_sc(room, "Alice", 7, 30, message, when)
        with Session.begin() as session:
            accented, same, name = session.scalars(text(f"SELECT id FROM `{archive}` ORDER BY id")).all()
            session.add_all([
                SuperChatLog(id=accented, **fields, message="cafe"),
                SuperChatLog(id=same, **fields, message="same"),
                SuperChatLog(id=name, **(fields | {"uname": "Alice "}), message="name"),
                SuperChatLog(id=1000, **fields, message="same"),
            ])

        path = f"/gift/sc?room_id={room}&month={month}"
        with TestClient(api_app.app) as direct:
            response = direct.get(path)
        assert response.status_code == 200
        expected = response.json()
        assert [(row["uname"], row["message"]) for row in expected["list"]] == [
            ("Alice", "CAFÉ"), ("Alice", "cafe"), ("Alice", "same"),
            ("Alice", "name"), ("Alice ", "name"), ("Alice", "same"),
        ]

        def fail_delete(_conn, _cursor, statement, _params, _ctx, _many):
            if statement.startswith("DELETE h FROM super_chat_log"):
                raise SQLAlchemyError("synthetic copy/delete interruption")

        event.listen(engine, "before_cursor_execute", fail_delete)
        try:
            assert archive_service.archive_super_chat_log(month) == 0
        finally:
            event.remove(engine, "before_cursor_execute", fail_delete)
        with Session() as session:
            assert session.get(SuperChatLog, 1000) is not None
            assert session.scalar(text(f"SELECT COUNT(*) FROM `{archive}`")) == 3

        # One new copy and one verified existing copy can be removed. Both
        # conflicts retain their originals even after the next startup sweep.
        assert archive_service.archive_super_chat_log(month) == 2
        assert archive_service.archive_super_chat_log() == 0
        assert "2 条 ID 冲突" in caplog.text
        with Session() as session:
            assert set(session.scalars(text("SELECT id FROM super_chat_log"))) == {10, accented, name}
            assert set(session.scalars(text(f"SELECT id FROM `{archive}`"))) == {accented, same, name, 1000}
        with TestClient(api_app.app) as direct:
            assert direct.get(path).json() == expected
        cache.prewarm()
        assert json.loads(gzip.decompress(store.read(month, "/gift/sc", room))) == expected
    finally:
        cache.reader.close()
        with engine.begin() as conn:
            conn.execute(text(f"DROP TABLE IF EXISTS `{archive}`"))


def test_real_entry_writes_archive_rollback_late_duplicates_and_cached_queries(services, monkeypatch):
    from sqlalchemy import event
    from sqlalchemy.exc import SQLAlchemyError

    from app.event_ingestion import now_local
    from app.repositories import entries

    store, engine, Session, _start = services
    monkeypatch.setattr(entries, "engine", engine)
    monkeypatch.setattr(entries, "Session", Session)
    monkeypatch.setattr(entries, "ARCHIVE_BATCH_SIZE", 2)
    recent = now_local().replace(microsecond=123000) - datetime.timedelta(minutes=1)
    old = datetime.datetime.fromisoformat("2001-01-02T00:00:00")
    old_rows = [{"room_id": 111111, "uid": 7, "event_time": old + datetime.timedelta(seconds=index)} for index in range(3)]
    rows = [{"room_id": 111111, "uid": 7, "event_time": recent}, *old_rows]
    archive = "room_entry_log_200101"
    cache = ApiCache(store)
    try:
        entries.save_entries([*rows, rows[0]])
        with Session() as session:
            assert session.query(RoomEntryLog).count() == 4
            assert session.get(RoomEntryLog, (111111, recent, 7)).event_time.microsecond == 123000

        def fail_delete(_conn, _cursor, statement, _parameters, _context, _many):
            if statement.startswith("DELETE FROM room_entry_log"):
                raise SQLAlchemyError("synthetic archive interruption")

        event.listen(engine, "before_cursor_execute", fail_delete)
        try:
            assert entries.archive_entries("200101") == 0
        finally:
            event.remove(engine, "before_cursor_execute", fail_delete)
        with Session() as session:
            assert session.query(RoomEntryLog).count() == 4
            assert session.scalar(text(f"SELECT COUNT(*) FROM `{archive}`")) == 0
        assert entries.archive_entries("200101") == 3
        assert entries.archive_entries("200101") == 0
        # A replay can live in the hot table while its original is already archived.
        entries.save_entries([old_rows[0]])
        cache.prewarm()
        assert len(cache.reader.history("200101").tables["room_entry_log"]) == 3
        monkeypatch.setattr(config, "API_CACHE_ENABLED", True)
        app = FastAPI()
        app.router.routes.extend(api_app.app.router.routes)
        app.state.api_cache = cache
        app.add_middleware(CacheMiddleware, owner=app)
        app.add_middleware(api_rate_limit.RateLimitMiddleware)
        with TestClient(app, client=("203.0.113.46", 123)) as client:
            room = client.get("/gift/entry?room_id=111111")
            assert room.status_code == 200
            assert room.json() == {"mode": "room", "room_id": 111111, "month": month_str(), "items": [{"uid": 7, "event_time": recent.isoformat() + "+08:00"}]}
            history = client.get("/gift/entry?uid=7&month=2001-01")
            assert history.status_code == 200 and len(history.json()["items"]) == 3
            for window in (1, 2):
                response = client.get(f"/gift/entry?cache={window}")
                assert response.status_code == 200 and len(response.json()["items"]) == 1
            unavailable = client.get("/gift/entry?uid=7&month=200102")
            assert unavailable.status_code == 200 and unavailable.json()["status"] == "unavailable"
        assert entries.archive_entries("200101") == 1
        with Session() as session:
            assert session.query(RoomEntryLog).count() == 1
            assert session.scalar(text(f"SELECT COUNT(*) FROM `{archive}`")) == 3
    finally:
        cache.reader.close()
        with engine.begin() as connection:
            connection.execute(text(f"DROP TABLE IF EXISTS `{archive}`"))


def test_real_entry_hour_window_merges_previous_archive_and_current_hot_rows(services, monkeypatch):
    from app.repositories import entries

    store, engine, Session, start = services
    monkeypatch.setattr(entries, "engine", engine)
    monkeypatch.setattr(entries, "Session", Session)
    previous_time = start - datetime.timedelta(minutes=30)
    current_time = start + datetime.timedelta(minutes=10)
    previous_month = previous_time.strftime("%Y%m")
    archive = f"room_entry_log_{previous_month}"
    reader = SnapshotReader(store, threading.Event())
    try:
        entries.save_entries([
            {"room_id": 111111, "uid": 7, "event_time": previous_time},
            {"room_id": 222222, "uid": 7, "event_time": current_time},
        ])
        assert entries.archive_entries(previous_month) == 1
        with reader.transaction():
            reader.query("SELECT room_id FROM room_info")
            rows = reader.read_entries(start - datetime.timedelta(minutes=40), start + datetime.timedelta(minutes=20))
        assert {(row["room_id"], row["event_time"]) for row in rows} == {(111111, previous_time), (222222, current_time)}
    finally:
        reader.close()
        with engine.begin() as connection:
            connection.execute(text(f"DROP TABLE IF EXISTS `{archive}`"))


def test_real_lua_two_ips_and_parallel_workers_share_per_ip_limit(services, monkeypatch):
    store, _engine, _Session, _start = services
    monkeypatch.setattr(config, "API_CACHE_ENABLED", True)
    limiter = api_rate_limit.limiter
    with ThreadPoolExecutor(max_workers=20) as executor:
        delays = list(executor.map(lambda _: limiter.retry_after("203.0.113.8"), range(60)))
    assert delays.count(0) == 20
    assert delays.count(1) == 40
    assert all(limiter.retry_after("203.0.113.9") == 0 for _ in range(20))
    assert not store.client.exists(store.key("ip:203.0.113.8"), store.key("daily:203.0.113.8"))
    assert limiter.client.ttl(store.key("daily:203.0.113.8")) in range(86401)


def test_real_atomic_generations_and_readiness_expiry(services):
    store, _engine, _Session, _start = services
    cache = ApiCache(store)
    cache.prewarm()
    current = month_str()
    generation = store.client.get(store.key(f"month:{current}"))
    payload = store.read(current, "/gift")
    assert isinstance(json.loads(gzip.decompress(payload)), list)
    store.client.hset(generation, "_snapshot", str(store.clock() - 31))
    with pytest.raises(CacheUnavailable):
        store.read(current, "/gift")
    cache.refresh_hot()
    assert store.read(current, "/gift") == payload
    assert 0 < store.client.ttl(generation) <= 5
    store.client.delete(store.key("ready"))
    with pytest.raises(CacheUnavailable):
        store.read(current, "/gift")
    cache.reader.close()


def test_real_room_visibility_keeps_mysql_writes_and_complete_snapshots(services, monkeypatch):
    from app import room_visibility
    from app.repositories import entries, monthly

    store, engine, Session, _start = services
    policy = room_visibility.RoomVisibilityStore(store.client, prefix=store.prefix)
    monkeypatch.setattr(room_visibility, "_store", policy)
    monkeypatch.setattr(entries, "engine", engine)
    monkeypatch.setattr(entries, "Session", Session)
    monkeypatch.setattr(monthly, "Session", Session)
    recent = datetime.datetime.now() - datetime.timedelta(minutes=1)
    entries.save_entries([
        {"room_id": room_id, "uid": 7, "event_time": recent}
        for room_id in (111111, 222222)
    ])
    cache = ApiCache(store)
    cache.prewarm()
    monkeypatch.setattr(config, "API_CACHE_ENABLED", True)
    app = FastAPI()
    app.router.routes.extend(api_app.app.router.routes)
    app.state.api_cache = cache
    app.add_middleware(CacheMiddleware, owner=app)
    app.add_middleware(room_visibility.RoomVisibilityMiddleware)
    app.add_middleware(api_rate_limit.RateLimitMiddleware)
    auth = {"X-API-Key": api_app.API_SECRET}
    try:
        with TestClient(app, client=("203.0.113.71", 123)) as client:
            response = client.post("/delete/room/temporary", json={"room_id": 111111}, headers=auth)
            assert response.status_code == 200 and response.json()["hidden"] is True
            assert store.client.ttl(policy.key) == -1
            assert room_visibility.RoomVisibilityStore(store.client, prefix=store.prefix).hidden_rooms() == {111111}
            for path in ("/gift", "/gift/by_month?month=190001"):
                assert all(row["room_id"] != 111111 for row in client.get(path).json())
            for path in ("live_sessions", "attention", "sc", "entry"):
                response = client.get(f"/gift/{path}?room_id=111111")
                assert response.status_code == 404 and response.json() == {"error": "房间不存在"}
            assert [row["room_id"] for row in client.get("/gift/entry?uid=7").json()["items"]] == [222222]

            # Use the real collector repository writer while publication is blocked.
            RoomStatsMonthly.add_amounts(111111, month_str(), gift=2.0)
            entries.save_entries([{"room_id": 111111, "uid": 7, "event_time": recent + datetime.timedelta(seconds=1)}])
            with Session() as session:
                assert float(session.get(RoomStatsMonthly, (111111, month_str())).gift) == 14.5
                assert session.get(LiveSession, 1).end_time is None
                assert session.query(RoomEntryLog).filter_by(room_id=111111).count() == 2
            cache.refresh_hot()
            raw = json.loads(gzip.decompress(store.read(month_str(), "/gift")))
            assert next(row for row in raw if row["room_id"] == 111111)["gift"] == 14.5
            assert all(row["room_id"] != 111111 for row in client.get("/gift").json())
            response = client.post("/restore/room/temporary", json={"room_id": 111111}, headers=auth)
            assert response.status_code == 200 and response.json()["hidden"] is False
            restored = next(row for row in client.get("/gift").json() if row["room_id"] == 111111)
            assert restored["gift"] == 14.5
            assert len(client.get("/gift/entry?room_id=111111").json()["items"]) == 2
    finally:
        cache.reader.close()


@pytest.fixture
def opening_ws(services, monkeypatch, tmp_path):
    from asyncio import Queue
    from app import metrics_runtime
    from app.repositories import live_sessions, live_session_snapshots, live_stats, monthly, payments, session_15m, session_duration, super_chat

    _, _, factory, first_day = services
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
    for module in (monthly, payments, live_sessions, live_session_snapshots, live_stats, session_15m, session_duration, super_chat):
        monkeypatch.setattr(module, "Session", factory)
    for key in ("CURRENT_SESSIONS", "STREAM_STARTS", "LAST_STATUS", "LIVE_INFO", "CONCURRENCY_CACHE",
                "PENDING_SESSION_ENDS", "DANMAKU_PENDING"):
        monkeypatch.setattr(runtime_state, key, {})
    for key in ("_buckets", "_failed_writes", "_opening_payments"):
        monkeypatch.setattr(metrics_runtime, key, {})
    for key in ("GUARD_FANS_QUEUE", "ATTENTION_QUEUE"):
        monkeypatch.setattr(runtime_state, key, Queue())
    return factory, first_day


def test_offline_ws_payments_and_danmaku_replay_at_confirmed_start(opening_ws, monkeypatch, request):
    from types import SimpleNamespace
    from app import danmaku_metrics, event_ingestion, metrics_runtime, monitoring_jobs, redis_metrics, ws_event_buffer
    from app.models import RoomBlindBoxMonthly

    factory, first_day = opening_ws
    room = 742001
    client = SimpleNamespace(room_id=room)
    start = first_day + datetime.timedelta(hours=12)
    timestamp = int(start.timestamp())
    month = start.strftime("%Y%m")
    whale_prefixes = (
        whale_metrics.WHALE_TOTALS_PREFIX, whale_metrics.WHALE_STATE_PREFIX,
        whale_metrics._UID_PREFIX, whale_metrics._DEDUPE_PREFIX, whale_metrics._RANK_PREFIX,
    )
    whale_keys = [f"{prefix}:{month}:{room}" for prefix in whale_prefixes]
    whale_client = whale_metrics._client
    whale_client.delete(*whale_keys)
    request.addfinalizer(lambda: whale_client.delete(*whale_keys))
    elapsed = [0.0]
    monkeypatch.setattr(ws_event_buffer, "monotonic", lambda: elapsed[0])
    monkeypatch.setattr(danmaku_metrics, "_started", first_day)
    payer_client = redis.Redis(host="127.0.0.1", port=int(os.environ["VR_CACHE_TEST_REDIS_PORT"]), db=12)
    monkeypatch.setattr(redis_metrics, "_client", payer_client)
    payer_client.set("vr:steel:room-cutover", start.strftime("%Y%m%d"))
    request.addfinalizer(lambda: payer_client.delete(f"vr:steel:{start:%Y%m%d}:{room}"))
    handler = event_ingestion.MyHandler()
    offline = {"live_status": 0}
    live = {"live_status": 1, "live_time": timestamp}
    assert monitoring_jobs._apply_room_status(room, offline, start)

    def send_gift(seconds, value, uid, cost=None):
        handler._on_gift(client, SimpleNamespace(
            gift_name="gift", uid=uid, uname="QA", num=1, timestamp=timestamp + seconds,
            coin_type="gold", total_price=value, total_coin=value if cost is None else cost,
            is_blind_box=cost is not None,
        ))

    client.health_snapshot = lambda: {"authenticated": True, "connected_at": 1}
    monkeypatch.setitem(runtime_state.ROOM_CLIENTS, room, client)
    handler.handle(client, {"cmd": "LIVE", "roomid": room, "live_time": timestamp})
    send_gift(-1, 10000, 99)
    send_gift(0, 2000, 101)
    send_gift(1, 1500, 101, cost=2000)
    handler.handle(client, {"cmd": "USER_TOAST_MSG_V2", "data": {
        "sender_uinfo": {"uid": 102, "base": {"name": "viewer"}},
        "guard_info": {"guard_level": 2, "start_time": timestamp + 2, "end_time": timestamp + 2},
        "pay_info": {"price": 19576000, "num": 12, "unit": "月"},
        "gift_info": {"gift_id": 1},
        "option": {"source": 1},
        "toast_msg": "",
    }})
    handler._on_super_chat(client, SimpleNamespace(uid=102, price=20, message="SC", start_time=timestamp+3))
    for delta in (-1, 0, 4):
        handler._on_danmaku(client, SimpleNamespace(uid=103, timestamp=timestamp+delta, dm_type=1))
    elapsed[0] = 45
    send_gift(46, 3000, 105)  # Upstream clock is one second ahead.
    send_gift(48, 4000, 106)  # Outside the replay tolerance.
    with factory() as sql:
        assert not sql.query(LiveSession).filter_by(room_id=room).count()
        assert sql.query(SuperChatLog).filter_by(room_id=room).count() == 1
    assert len(runtime_state.WS_EVENT_BUFFERS[room].events) == 10
    assert not monitoring_jobs._apply_room_status(room, {"live_status": 1}, start)
    now = start + datetime.timedelta(seconds=45)
    for _ in range(2):
        assert monitoring_jobs._apply_room_status(room, live, now)
    assert room not in runtime_state.WS_EVENT_BUFFERS
    sid = runtime_state.CURRENT_SESSIONS[room]
    request.addfinalizer(lambda: payer_client.delete(
        f"vr:payer:session:{sid}", f"vr:payer:bucket:{sid}:0",
        f"vr:payer:day:{start:%Y%m%d}:{room}", f"vr:payer:month:{start:%Y%m}:{room}", f"vr:steel:{start:%Y%m%d}",
    ))
    send_gift(49, 1000, 104)
    metrics_runtime.checkpoint_session(sid, start + datetime.timedelta(seconds=50))
    assert [int(value) for value in whale_client.hmget(
        whale_keys[0], "gift_revenue", "guard_revenue", "super_chat_revenue", "event_count",
    )] == [21500, 19176000, 20000, 8]
    with factory() as sql:
        for row in (sql.get(LiveSession, sid), sql.get(LiveSession15mStats, (sid, 0))):
            assert (row.gift, row.guard, row.super_chat, row.payer_count) == (7.5, 19176, 20, 4)
            assert (row.blind_box_count, row.blind_box_profit) == (1, -5)
            assert row.danmaku_count == row.emoticon_danmaku_count == 2
            assert row.danmaku_user_count == 1
        for row in (sql.get(RoomStatsMonthly, (room, month)), sql.get(RoomLiveStats, (room, start.date()))):
            assert (row.gift, row.guard, row.super_chat, row.payer_count) == (21.5, 19176, 20, 6)
        assert sql.query(RoomBlindBoxMonthly).filter_by(room_id=room).one().blind_box_count == 1
        assert sql.get(RoomLiveStats, (room, start.date())).steel_coin_count == 1
        assert sql.query(SuperChatLog).filter_by(room_id=room).count() == 1


def test_preparing_and_live_in_one_poll_interval_resume_mysql_session(opening_ws, monkeypatch):
    from dataclasses import replace
    from types import SimpleNamespace
    from app import event_ingestion, monitoring_jobs

    factory, first_day = opening_ws
    room = 742004
    start = first_day + datetime.timedelta(hours=12)
    ts = int(start.replace(tzinfo=runtime_state.SHANGHAI).timestamp())
    tick = start
    client = SimpleNamespace(room_id=room, is_authenticated=True,
                             health_snapshot=lambda: {"authenticated": True, "connected_at": 1})
    monkeypatch.setitem(runtime_state.ROOM_CLIENTS, room, client)
    monkeypatch.setattr(monitoring_jobs.room_config, "get_room_ids", lambda: [room])
    monkeypatch.setattr(event_ingestion, "now_local", lambda: tick)
    deps = replace(monitoring_jobs.lifecycle_dependencies(), capture_end_snapshot=None)
    monkeypatch.setattr(monitoring_jobs, "lifecycle_dependencies", lambda: deps)
    candidates = {}
    handler = event_ingestion.MyHandler()

    def poll(second, live_start):
        nonlocal tick
        tick = start + datetime.timedelta(seconds=second)
        monitoring_jobs._observe_room_status(room, {
            "room_id": room, "uid": 123, "live_status": int(live_start is not None),
            "live_time": ts + live_start if live_start is not None else 0,
        }, None, candidates, detail=False)

    def gift(second):
        handler._on_gift(client, SimpleNamespace(
            coin_type="gold", num=1, total_coin=1000, total_price=1000, is_blind_box=False,
            timestamp=ts + second, uid=second, gift_name="gift", uname="QA", tid=f"test-{second}",
        ))

    poll(0, 0)
    sid = runtime_state.CURRENT_SESSIONS[room]
    poll(15, 0)
    gift(16)
    tick = start + datetime.timedelta(seconds=18)
    handler.handle(client, {"cmd": "PREPARING", "roomid": str(room), "send_time": (ts + 18) * 1000})
    gift(19)
    tick = start + datetime.timedelta(seconds=24)
    handler.handle(client, {"cmd": "LIVE", "roomid": room, "live_time": ts + 24})
    gift(25)
    with factory() as sql:
        assert sql.get(LiveSession, sid).gift == 1
    poll(30, 24)
    assert runtime_state.CURRENT_SESSIONS[room] == sid
    assert room not in runtime_state.WS_EVENT_BUFFERS
    poll(45, None)
    poll(226, None)
    with factory() as sql:
        row = sql.query(LiveSession).filter_by(room_id=room).one()
        assert (row.id, row.start_time, row.end_time, row.gift) == (sid, start, start + datetime.timedelta(seconds=45), 2)
        assert sql.get(LiveSession15mStats, (sid, 0)).gift == 2
        daily = sql.get(RoomLiveStats, (room, start.date()))
        assert (daily.duration, daily.gift) == (18 + 21, 3)


@pytest.mark.parametrize("failure", ["lost_sql_ack", "redis_unavailable"])
def test_opening_payment_retry_preserves_event_buckets(opening_ws, monkeypatch, failure):
    from dataclasses import replace
    from sqlalchemy.exc import SQLAlchemyError
    from app import metrics_runtime, monitoring_jobs
    from app.repositories import session_15m

    factory, start = opening_ws
    lifecycle = replace(monitoring_jobs.lifecycle_dependencies(), capture_end_snapshot=None)
    monkeypatch.setattr(monitoring_jobs, "lifecycle_dependencies", lambda: lifecycle)
    room = 742002
    assert monitoring_jobs._apply_room_status(room, {"live_status": 1, "live_time": int(start.timestamp())}, start)
    sid = runtime_state.CURRENT_SESSIONS[room]
    boundary = start + datetime.timedelta(minutes=15)
    restart = boundary - datetime.timedelta(seconds=2)
    assert monitoring_jobs._apply_room_status(room, {"live_status": 0}, restart - datetime.timedelta(seconds=3))
    # An in-flight sample has already advanced the bucket past the earlier gift.
    metrics_runtime.record_concurrency(sid, boundary, 9)
    window = runtime_state.await_live_segment(room)
    window.add(room, boundary, {"gift": 2}, 7)
    window.add(room, boundary - datetime.timedelta(seconds=1), {"gift": 3}, 7)
    window.add(room, restart - datetime.timedelta(seconds=1), {"gift": 100}, 9)

    def lose_ack(*args):
        session_15m.save_opening_payments(*args)
        raise SQLAlchemyError("lost commit acknowledgement")

    def redis_down(*args):
        raise redis.ConnectionError("offline")

    with monkeypatch.context() as interrupted:
        if failure == "lost_sql_ack":
            interrupted.setattr(metrics_runtime, "save_opening_payments", lose_ack)
        else:
            interrupted.setattr(metrics_runtime, "opening_payer_sizes", redis_down)
        assert monitoring_jobs._apply_room_status(room, {"live_status": 1, "live_time": int(restart.timestamp())}, boundary)
        assert runtime_state.CURRENT_SESSIONS[room] == sid
        assert metrics_runtime.pending_payment_rooms() == {room}
        metrics_runtime.record_concurrency(sid, boundary + datetime.timedelta(minutes=15), 10)
    metrics_runtime.retry_failed_buckets()
    assert not metrics_runtime.pending_payment_rooms()
    with factory() as sql:
        assert (sql.get(LiveSession, sid).gift, sql.get(LiveSession, sid).payer_count) == (5, 1)
        rows = sql.query(LiveSession15mStats).filter_by(session_id=sid).order_by(LiveSession15mStats.bucket_index).all()
        assert [(r.gift, r.payer_count, r.sample_count) for r in rows] == [(3, 1, 0), (2, 1, 1)]


@pytest.mark.parametrize("failure", ["redis_unavailable", "lost_sql_ack"])
def test_opening_payments_survive_collector_restart(opening_ws, monkeypatch, request, failure):
    from sqlalchemy.exc import SQLAlchemyError
    from app import bootstrap, metrics_runtime, monitoring_jobs, redis_metrics
    from app.repositories import payments, session_15m

    factory, start = opening_ws
    room = 742003
    now = start + datetime.timedelta(seconds=5)
    redis_url = f"redis://127.0.0.1:{os.environ['VR_CACHE_TEST_REDIS_PORT']}/13"
    payer_client = redis.Redis.from_url(redis_url, decode_responses=True)
    monkeypatch.setattr(redis_metrics, "_client", payer_client)
    assert monitoring_jobs._apply_room_status(room, {"live_status": 0}, start)
    payments.persist_payment(payments.Payment.create(room, now, 101, "gift", 5000, ("legacy:1",)))
    # Exercise restoration of a v1.2.0 opening-payment journal in a new process.
    runtime_state.await_live_segment(room).add(room, now, {"gift": 5}, 101)

    def interrupted_redis(*args):
        raise redis.ConnectionError("synthetic outage")

    def lost_ack(*args):
        session_15m.save_opening_payments(*args)
        raise SQLAlchemyError("lost commit acknowledgement")

    with monkeypatch.context() as faults:
        if failure == "redis_unavailable":
            faults.setattr(metrics_runtime, "opening_payer_sizes", interrupted_redis)
        else:
            faults.setattr(metrics_runtime, "save_opening_payments", lost_ack)
        assert monitoring_jobs._apply_room_status(room, {"live_status": 1, "live_time": int(start.timestamp())}, now)
        sid = runtime_state.CURRENT_SESSIONS[room]
        bootstrap._flush_active_metrics(now)
        assert metrics_runtime.pending_payment_rooms() == {room}
    request.addfinalizer(lambda: payer_client.delete(
        f"vr:payer:session:{sid}", f"vr:payer:bucket:{sid}:0",
        f"vr:payer:day:{start:%Y%m%d}:{room}", f"vr:payer:month:{start:%Y%m}:{room}",
    ))
    env = {**os.environ, "ROOMS_JSON_PATH": runtime_state.ROOMS_JSON_PATH, "DB_HOST": "127.0.0.1",
           "DB_NAME": "vr_cache_test", "DB_USER": "root", "DB_PASSWORD": "vr_cache_test",
           "DB_PORT": os.environ["VR_CACHE_TEST_MYSQL_PORT"], "REDIS_URL": redis_url}
    subprocess.run([sys.executable, "-c", """
import sys
from datetime import datetime, timedelta
from app import metrics_runtime as metrics
sid, room = map(int, sys.argv[1:3])
start = datetime.fromisoformat(sys.argv[3])
metrics.load_opening_payments()
assert metrics.pending_payment_rooms() == {room}
metrics.restore_session(sid, room, start)
metrics.retry_failed_buckets()
# Force an absolute checkpoint after replay, including when SQL committed before the restart.
metrics.record_concurrency(sid, start + timedelta(seconds=6), 4)
metrics.checkpoint_session(sid, start + timedelta(seconds=7))
metrics.load_opening_payments()
assert not metrics.pending_payment_rooms()
""", str(sid), str(room), start.isoformat()], cwd=config.PROJECT_ROOT, env=env, check=True, timeout=30)
    with factory() as sql:
        for row in (sql.get(LiveSession, sid), sql.get(LiveSession15mStats, (sid, 0)),
                    sql.get(RoomStatsMonthly, (room, start.strftime("%Y%m"))),
                    sql.get(RoomLiveStats, (room, start.date()))):
            assert (row.gift, row.payer_count) == (5, 1)


def test_danmaku_senders_from_web_event_to_redis_archive_and_api(services, monkeypatch):
    import asyncio
    from conftest import _ORIG_INSPECT
    from app.ws_event_buffer import RoomEventBuffer
    from types import SimpleNamespace
    from app import archive_service, danmaku_archive, danmaku_metrics as dm, event_ingestion
    from app import metrics_runtime, monitoring_jobs
    from app.repositories import live_sessions, live_session_snapshots, monthly, session_15m, tables

    store, engine, factory, _ = services
    port = int(os.environ["VR_CACHE_TEST_REDIS_PORT"])
    for name, db in (("users", 3), ("ranks", 4)):
        monkeypatch.setattr(dm, name, redis.Redis(host="127.0.0.1", port=port, db=db, decode_responses=True))
    monkeypatch.setattr(dm, "PREFIX", store.key("danmaku"))
    start = datetime.datetime(2003, 1, 31, 23, 50)
    monkeypatch.setattr(dm, "_started", datetime.datetime(2002, 1, 1))
    for module in (danmaku_archive, monthly, live_sessions, live_session_snapshots, session_15m, archive_service):
        monkeypatch.setattr(module, "Session", factory)
    for module in (tables, archive_service):
        monkeypatch.setattr(module, "engine", engine)
        monkeypatch.setattr(module, "inspect", _ORIG_INSPECT)
    monkeypatch.setattr(session_15m, "inspect", _ORIG_INSPECT)
    monkeypatch.setattr(config, "API_CACHE_ENABLED", False)
    rid = 333333
    sid = LiveSession.start_session(rid, start, "QA")
    assert sid
    monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {})
    monkeypatch.setattr(metrics_runtime, "_buckets", {})
    monkeypatch.setitem(runtime_state.LAST_STATUS, rid, 0)
    handler = event_ingestion.MyHandler()

    def receive(minute, uid):
        handler._on_danmaku(SimpleNamespace(room_id=rid), SimpleNamespace(
            uid=uid, timestamp=int((start + datetime.timedelta(minutes=minute)).timestamp()),
            dm_type=1 if minute in (0, 3, 15) else 0,
            msg="[大笑][大笑]", mode_info={"extra": {"emots": {"[大笑]": {}}}},
        ))

    async def first_status():
        runtime_state.WS_EVENT_BUFFERS[rid] = RoomEventBuffer()
        receive(0, 99)
        assert rid not in runtime_state.DANMAKU_PENDING
        metrics_runtime.start_session(sid, rid, start)
        monkeypatch.setitem(runtime_state.CURRENT_SESSIONS, rid, sid)
        monkeypatch.setitem(runtime_state.LAST_STATUS, rid, 1)
        event_ingestion.release_ws_buffer(rid, start, start + datetime.timedelta(seconds=10))

    asyncio.run(first_status())
    for minute, uid in [(1, 99), (2, 42), (3, "unknown"), (15, 42), (16, 50)]:
        receive(minute, uid)
        if minute in (2, 16):
            monitoring_jobs.flush_pending_danmaku_for_room(rid, sid)

    assert rid not in runtime_state.DANMAKU_PENDING
    assert dm.users.scard(f"{dm.PREFIX}:users:session:{sid}") == 3
    assert dm.ranks.zscore(f"{dm.PREFIX}:rank:session:{sid}", "99") == 2
    assert float(dm.snapshot(f"session:{sid}")["top1"]) == pytest.approx(2 / 6)
    with factory() as sql:
        row = sql.get(LiveSession, sid)
        assert row.danmaku_count == 6 and row.danmaku_user_count == 3
        assert row.emoticon_danmaku_count == 3
        assert [sql.get(RoomStatsMonthly, (rid, m)).emoticon_danmaku_count for m in ("200301", "200302")] == [2, 1]
        assert [sql.get(LiveSession15mStats, (sid, b)).emoticon_danmaku_count for b in (0, 1)] == [2, 1]
        assert row.danmaku_top1_ratio is None
        assert dm.report(row, f"session:{sid}", live=True)["dependency"]["top1"] == 0.3333
        assert [sql.get(RoomStatsMonthly, (rid, m)).danmaku_user_count for m in ("200301", "200302")] == [2, 2]
        assert [sql.get(LiveSession15mStats, (sid, b)).danmaku_user_count for b in (0, 1)] == [2, 2]

    LiveSession.close_session_by_id(sid, start + datetime.timedelta(minutes=20))
    LiveSession.update_concurrency_by_id(sid, avg_concurrency=12.34567)
    danmaku_archive.register_month("200301")
    danmaku_archive.archive_danmaku_metrics("200301")
    assert dm.snapshot(f"session:{sid}")["state"] == "archived"
    assert dm.snapshot(f"month:200301:{rid}")["state"] == "archived"
    from app import metric_archive_retention
    monkeypatch.setattr(metric_archive_retention, "Session", factory)
    metric_archive_retention.refresh_retention()
    assert not dm.users.exists(f"{dm.PREFIX}:users:bucket:{sid}:0", f"{dm.PREFIX}:users:session:{sid}")
    assert not dm.ranks.exists(f"{dm.PREFIX}:summary:session:{sid}", f"{dm.PREFIX}:rank:session:{sid}")
    monthly_ttl = dm.ranks.ttl(f"{dm.PREFIX}:rank:month:200301:{rid}")
    assert 3 * 86400 - 60 < monthly_ttl <= 3 * 86400
    assert dm.users.ttl(f"{dm.PREFIX}:users:month:200302:{rid}") == -1
    with factory() as sql:
        month = sql.get(RoomStatsMonthly, (rid, "200301"))
        assert month.danmaku_status == "archived" and float(month.danmaku_top1_ratio) == 0.5
        silent = sql.get(RoomStatsMonthly, (222222, "200301"))
        assert silent.danmaku_user_count == 0 and silent.danmaku_status == "archived"
        assert silent.emoticon_danmaku_count == 0
        assert silent.danmaku_top1_ratio is None
        assert sql.get(LiveSession, sid).avg_concurrency == pytest.approx(12.35)
    try:
        assert archive_service.archive_live_session("200301") == 1
        path = f"/gift/live_sessions?room_id={rid}&month=200301"
        with TestClient(api_app.app) as client:
            monthly_api = client.get("/gift/by_month?month=200301").json()
            monthly_room = next(item for item in monthly_api if item["room_id"] == rid)
            assert {key for key in monthly_room if "danmaku" in key} == {"danmaku"}
            monthly_danmaku = monthly_room["danmaku"]
            assert (monthly_danmaku["total"], monthly_danmaku["user_count"], monthly_danmaku["emoticon"]) == (4, 2, 2)
            assert monthly_danmaku["dependency"] == {
                "status": "archived", "top1": 0.5, "top5": 0.75, "top10": 0.75,
                "top1_percent": 0.5,
            }
            result = client.get(path + "&stats_15m=1").json()["sessions"][0]
            assert {key for key in result if "danmaku" in key} == {"danmaku"}
            session_danmaku = result["danmaku"]
            assert (session_danmaku["total"], session_danmaku["user_count"], session_danmaku["emoticon"]) == (6, 3, 3)
            assert session_danmaku["dependency"] == {
                "status": "archived", "top1": 0.3333, "top5": 0.8333, "top10": 0.8333,
                "top1_percent": 0.3333,
            }
            assert result["avg_concurrency"] == 12.35
            for bucket, total, emoticon in zip(result["stats_15m"], [4, 2], [2, 1], strict=True):
                assert {key for key in bucket if "danmaku" in key} == {"danmaku"}
                assert bucket["danmaku"] == {
                    "total": total, "emoticon": emoticon, "captain": 0, "admiral": 0,
                    "governor": 0, "normal": total, "user_count": 2,
                }
            assert "stats_15m" not in client.get(path).json()["sessions"][0]
        reader = SnapshotReader(store, threading.Event())
        try:
            reader.current(discover=True)
            from app.api_cache_payloads import PayloadBuilder
            body = PayloadBuilder().build(reader.history("200301"))
            cached = json.loads(gzip.decompress(body[f"{LIVE_SESSIONS_WITH_STATS_CACHE_PATH}:{rid}"]))
            assert cached["sessions"] == [result]
            month_rows = json.loads(gzip.decompress(body["/gift/by_month"]))
            assert next(item for item in month_rows if item["room_id"] == rid) == monthly_room
        finally:
            reader.close()
    finally:
        with engine.begin() as conn:
            for table in ("live_session_200301", "live_session_15m_stats_200301"):
                conn.execute(text(f"DROP TABLE IF EXISTS `{table}`"))


def test_old_archive_without_sender_columns_keeps_new_rows_readable(crossmonth_sessions, monkeypatch):
    from app import archive_service, danmaku_metrics as dm, database
    from conftest import _ORIG_INSPECT

    cache, engine, factory = crossmonth_sessions
    assert archive_service.archive_live_session("200101", session_ids=(11,)) == 1
    with engine.begin() as conn:
        drops = ", ".join(f"DROP COLUMN {name}" for name in (*dm.COLUMNS, "emoticon_danmaku_count"))
        conn.execute(text(f"ALTER TABLE live_session_200101 MODIFY avg_concurrency FLOAT, {drops}"))
        conn.execute(text(
            "ALTER TABLE live_session_15m_stats_200101 MODIFY avg_concurrency FLOAT, "
            "DROP COLUMN danmaku_user_count, DROP COLUMN emoticon_danmaku_count"
        ))
        conn.execute(text("UPDATE live_session_200101 SET avg_concurrency=7.3456"))
        conn.execute(text("UPDATE live_session_15m_stats_200101 SET avg_concurrency=8.7654"))
        conn.execute(text(
            "ALTER TABLE live_session MODIFY avg_concurrency FLOAT, "
            "DROP COLUMN danmaku_status, DROP COLUMN emoticon_danmaku_count, DROP COLUMN concurrency_integrated"
        ))
        conn.execute(text(
            "ALTER TABLE live_session_15m_stats MODIFY avg_concurrency FLOAT, "
            "DROP COLUMN danmaku_user_count, DROP COLUMN emoticon_danmaku_count, "
            "DROP COLUMN concurrency_area_ms, DROP COLUMN concurrency_covered_ms, DROP COLUMN concurrency_until_ms"
        ))
    monkeypatch.setattr(database, "engine", engine)
    monkeypatch.setattr(database, "inspect", _ORIG_INSPECT)
    database.ensure_runtime_schema()
    schema = _ORIG_INSPECT(engine)
    for table in ("live_session", "live_session_15m_stats"):
        hot = {col["name"]: col for col in schema.get_columns(table)}
        archive = {col["name"]: col for col in schema.get_columns(table + "_200101")}
        extra = ("concurrency_integrated",) if table == "live_session" else (
            "concurrency_area_ms", "concurrency_covered_ms", "concurrency_until_ms")
        assert all(hot[name]["nullable"] for name in extra)
        assert hot["avg_concurrency"]["type"].scale == 2
        assert type(archive["avg_concurrency"]["type"]).__name__ == "FLOAT"
        assert "danmaku_user_count" in hot and "danmaku_user_count" not in archive
        assert "emoticon_danmaku_count" in hot and "emoticon_danmaku_count" not in archive
    with factory.begin() as sql:
        row = sql.get(LiveSession, 12)
        row.end_time = datetime.datetime(2001, 2, 1)
        row.danmaku_status, row.danmaku_user_count, row.danmaku_top1_ratio = "archived", 4, 0.5
        row.emoticon_danmaku_count = 2
        sql.get(LiveSession15mStats, (12, 0)).emoticon_danmaku_count = 1
        sql.get(LiveSession15mStats, (12, 0)).danmaku_user_count = 3
    assert archive_service.archive_live_session("200101", session_ids=(12,)) == 0
    cache.prewarm()
    cached = json.loads(gzip.decompress(cache.store.read("200101", LIVE_SESSIONS_WITH_STATS_CACHE_PATH, 111111)))
    monkeypatch.setattr(config, "API_CACHE_ENABLED", False)
    with TestClient(api_app.app) as client:
        direct = client.get("/gift/live_sessions?room_id=111111&month=200101&stats_15m=1").json()
    assert direct == cached
    old, new = direct["sessions"]
    old_bucket = old["stats_15m"][0]["danmaku"]
    assert old["danmaku"]["user_count"] is None and old["danmaku"]["dependency"]["status"] == "unavailable"
    assert old_bucket["user_count"] is None
    assert old["danmaku"]["emoticon"] is None and old_bucket["emoticon"] is None
    assert (old["avg_concurrency"], old["stats_15m"][0]["avg_concurrency"]) == (7.35, 8.77)
    new_bucket = new["stats_15m"][0]["danmaku"]
    assert new["danmaku"]["user_count"] == 4 and new["danmaku"]["dependency"]["top1"] == 0.5
    assert new_bucket["user_count"] == 3
    assert (new["danmaku"]["emoticon"], new_bucket["emoticon"]) == (2, 1)


def test_hot_restart_continues_open_session_and_partial_bucket(services, monkeypatch, request):
    import asyncio
    from conftest import _ORIG_INSPECT
    from app import DanmakuCounts, bootstrap, metrics_runtime, monitoring_jobs, redis_metrics
    from app.repositories import live_sessions, session_15m

    _, _, factory, _ = services
    monkeypatch.setattr(live_sessions, "Session", factory)
    monkeypatch.setattr(session_15m, "Session", factory)
    monkeypatch.setattr(session_15m, "inspect", _ORIG_INSPECT)
    port = int(os.environ["VR_CACHE_TEST_REDIS_PORT"])
    client = redis.Redis(host="127.0.0.1", port=port, db=0)
    monkeypatch.setattr(redis_metrics, "_client", client)
    for name in ("LAST_STATUS", "CURRENT_SESSIONS", "STREAM_STARTS", "LIVE_INFO", "CONCURRENCY_CACHE",
                 "PENDING_SESSION_ENDS", "SESSION_END_SNAPSHOTS", "LOCKED_ROOM_UNTIL", "FORCED_OFFLINE_AT",
                 "DANMAKU_PENDING"):
        monkeypatch.setattr(runtime_state, name, {})
    monkeypatch.setattr(metrics_runtime, "_buckets", {})
    monkeypatch.setattr(metrics_runtime, "_failed_writes", {})
    monkeypatch.setattr(runtime_state, "GUARD_FANS_QUEUE", asyncio.Queue())
    room = 444444
    start = datetime.datetime(2003, 1, 31, 23, 50)

    def when(minutes):
        return start + datetime.timedelta(minutes=minutes)

    sid = LiveSession.start_session(room, start, "month boundary")
    assert sid is not None
    # This fixture represents an already open, pre-integral session.
    with factory.begin() as sql:
        sql.get(LiveSession, sid).concurrency_integrated = None
    keys = [f"vr:payer:session:{sid}", *(f"vr:payer:bucket:{sid}:{i}" for i in range(3))]
    keys.extend(f"vr:payer:{period}:{date}:{room}" for period, date in
                [("day", "20030131"), ("day", "20030201"), ("month", "200301"), ("month", "200302")])
    request.addfinalizer(lambda: client.delete(*keys))
    request.addfinalizer(lambda: client.hdel(redis_metrics._RECEIPTS, *keys))
    runtime_state.CURRENT_SESSIONS[room] = sid
    monitoring_jobs.init_concurrency_cache(room, sid, start)

    def payment(minute, uid, gift):
        timestamp = when(minute)
        registration = redis_metrics.register_payer(room, sid, metrics_runtime.current_bucket_index(sid, timestamp),
                                                   uid, timestamp.date(), timestamp.strftime("%Y%m"))
        LiveSession.set_payer_count(sid, registration.session.size)
        metrics_runtime.record_payment(sid, timestamp, gift=gift, payer_added=registration.bucket.added)

    def sample(minute, count):
        monkeypatch.setattr(monitoring_jobs, "_now", lambda: when(minute))
        monitoring_jobs.update_concurrency_cache(room, sid, count)

    def restart(minute, *, legacy_exit=False):
        bootstrap._flush_active_metrics(when(minute))
        assert client.exists(f"vr:payer:session:{sid}")
        if legacy_exit:
            client.delete(f"vr:payer:session:{sid}")
        metrics_runtime._buckets.clear()
        for name in ("CURRENT_SESSIONS", "STREAM_STARTS", "LAST_STATUS", "CONCURRENCY_CACHE", "LAST_LIVE_OBSERVATIONS"):
            getattr(runtime_state, name).clear()
        # Upstream reports a later segment. The DB session still owns the original buckets.
        info = {"live_status": 1, "live_time": int(when(15).timestamp()), "title": "same session"}
        assert monitoring_jobs._apply_room_status(room, info, when(minute))
        assert runtime_state.CURRENT_SESSIONS[room] == sid
        assert runtime_state.GUARD_FANS_QUEUE.get_nowait() == (room, None, None)
        assert runtime_state.CONCURRENCY_CACHE[room].get("last") is None
        assert metrics_runtime.danmaku_bucket_target(sid, when(17)).bucket_index == 1

    payment(1, 801, 3)
    sample(2, 100)
    payment(16, 801, 4)
    payment(17, 802, 6)
    sample(16, 20)
    sample(17, 31)
    metrics_runtime.record_payment(sid, when(17), guard=3, super_chat=5, blind_box_count=2, blind_box_profit=-9)
    assert metrics_runtime.record_danmaku(sid, when(17), DanmakuCounts(total=1, emoticon=1, normal=1))
    # Also exercise restoration of the pre-upgrade row (only average and count available).
    with factory.begin() as sql:
        sql.get(LiveSession15mStats, (sid, 0)).concurrency_total = None
    restart(18, legacy_exit=True)
    assert client.scard(f"vr:payer:session:{sid}") == 2
    restart(19)
    payment(20, 801, 0)
    payment(21, 803, 2)
    sample(21, 30)
    sample(31, 5)
    restart(32)
    assert monitoring_jobs.finalize_concurrency_cache(room, sid) == (37.2, 100)
    assert client.scard(f"vr:payer:session:{sid}") == 3
    metrics_runtime.flush_session(sid, when(33))
    LiveSession.close_session_by_id(sid, when(33))
    assert client.scard(f"vr:payer:session:{sid}") == 3
    from app import metric_archive_retention
    from app.models.recovery import MetricArchiveReceipt
    with factory() as sql:
        for key in (f"vr:payer:session:{sid}", f"vr:payer:bucket:{sid}:1"):
            receipt = sql.get(MetricArchiveReceipt, key)
            end_utc = when(33).replace(tzinfo=runtime_state.SHANGHAI).astimezone(datetime.timezone.utc)
            assert (receipt.archived_at, receipt.pending) == (end_utc.replace(tzinfo=None), 1)
    monkeypatch.setattr(metric_archive_retention, "Session", factory)
    metric_archive_retention.refresh_retention()
    # The historical fixture ended more than 72 hours ago, even though it is still in the hot table.
    assert not client.exists(f"vr:payer:session:{sid}")
    with factory() as sql:
        parent = sql.get(LiveSession, sid)
        assert (parent.payer_count, parent.start_time, parent.end_time) == (3, start, when(33))
        rows = sql.query(LiveSession15mStats).filter_by(session_id=sid).order_by(LiveSession15mStats.bucket_index).all()
        assert [(r.bucket_index, r.gift, r.payer_count, r.avg_concurrency, r.sample_count) for r in rows] == [
            (0, 3, 1, 100, 1), (1, 12, 3, 27, 3), (2, 0, 0, 5, 1),
        ]
        bucket = rows[1]
        assert (bucket.month, bucket.start_time, bucket.end_time) == ("200301", when(15), when(30))
        assert (bucket.guard, bucket.super_chat, bucket.blind_box_count, bucket.blind_box_profit) == (3, 5, 2, -9)
        assert (bucket.danmaku_count, bucket.emoticon_danmaku_count, bucket.concurrency_total) == (1, 1, 81)


def test_attention_migration_readiness_recovers_after_metadata_lock(services, monkeypatch):
    from conftest import _ORIG_INSPECT
    from sqlalchemy.exc import OperationalError
    from app import database, health_check

    _, engine, _, _ = services
    monkeypatch.setattr(database, "engine", engine)
    monkeypatch.setattr(database, "inspect", _ORIG_INSPECT)
    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE attention MODIFY attention INT NOT NULL"))
    assert health_check.measured(health_check.probe_database)["status"] == "schema_mismatch"
    columns = _ORIG_INSPECT(engine).get_columns("attention")
    with engine.begin() as holding_lock:
        holding_lock.execute(text("SELECT 1 FROM attention LIMIT 1"))
        with pytest.raises(OperationalError) as error:
            database.ensure_nullable_daily_attention("attention", columns)
        assert error.value.orig.args[0] == 1205
    assert health_check.measured(health_check.probe_database)["status"] == "schema_mismatch"
    database.ensure_runtime_schema()
    assert health_check.measured(health_check.probe_database)["status"] == "ok"


def test_danmaku_rank_eviction_preserves_counts_on_settlement(services, monkeypatch):
    from app import DanmakuBucketTarget, DanmakuCounts, PendingDanmaku, danmaku_archive
    from app import danmaku_metrics as dm, monitoring_jobs
    from app.repositories import live_session_snapshots, live_sessions, monthly, session_15m

    store, _, factory, start = services
    month, room = start.strftime("%Y%m"), 456789
    for module in (live_sessions, live_session_snapshots, monthly, session_15m, danmaku_archive):
        monkeypatch.setattr(module, "Session", factory)
    port = int(os.environ["VR_CACHE_TEST_REDIS_PORT"])
    monkeypatch.setattr(dm, "PREFIX", store.key("danmaku"))
    monkeypatch.setattr(dm, "_started", start)
    monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {})
    with redis.Redis(port=port, db=3, decode_responses=True) as users, redis.Redis(
        port=port, db=4, decode_responses=True
    ) as ranks:
        monkeypatch.setattr(dm, "users", users)
        monkeypatch.setattr(dm, "ranks", ranks)
        sid = LiveSession.start_session(room, start, "A")
        scopes = [f"session:{sid}", f"month:{month}:{room}"]
        target = DanmakuBucketTarget(sid, room, month, 0, start, start + datetime.timedelta(minutes=15))
        for count in (4, 1):
            pending = runtime_state.DANMAKU_PENDING[room] = PendingDanmaku()
            pending.add(start, DanmakuCounts(total=count, normal=count), target, uid=42)
            monitoring_jobs.flush_pending_danmaku_for_room(room)
            assert room not in runtime_state.DANMAKU_PENDING
            if count == 4:
                for scope in scopes:
                    assert dm.ratio_values(dm.snapshot(scope))["top1"] == 1
                    assert ranks.delete(f"{dm.PREFIX}:rank:{scope}") == 1

        LiveSession.close_session_by_id(sid, start + datetime.timedelta(minutes=1))
        danmaku_archive._settle(RoomStatsMonthly, (room, month), scopes[1], start)
        with factory() as sql:
            rows = [sql.get(LiveSession, sid), sql.get(RoomStatsMonthly, (room, month))]
            for row, scope in zip(rows, scopes, strict=True):
                assert (row.danmaku_count, row.danmaku_user_count, row.danmaku_status) == (5, 1, "partial")
                report = dm.report(row, scope, live=False)
                assert report["user_count"] == 1
                assert all(report["dependency"][key] is None for key in dm.RATIOS)
            bucket = sql.get(LiveSession15mStats, (sid, 0))
            assert (bucket.danmaku_count, bucket.danmaku_user_count) == (5, 1)
        for client in (users, ranks):
            keys = list(client.scan_iter(match=f"{dm.PREFIX}:*"))
            if keys:
                client.delete(*keys)


def test_restart_room_names_use_one_read_and_only_changed_rows(services, monkeypatch):
    from sqlalchemy import event
    from app import bootstrap, room_config
    from app.repositories import info

    _, engine, factory, _ = services
    monkeypatch.setattr(info, "Session", factory)
    names = {111111: "Renamed", 333333: "Added"}
    monkeypatch.setattr(room_config, "get_room_anchors", lambda: names)
    statements = []

    def capture(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement.split()[0])

    event.listen(engine, "before_cursor_execute", capture)
    try:
        bootstrap.init_room_info()
        assert statements == ["SELECT", "INSERT"]
        statements.clear()
        bootstrap.init_room_info()
        assert statements == ["SELECT"]
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    with factory() as sql:
        assert sql.get(RoomInfo, 111111).attention == 12345
        assert [sql.get(RoomInfo, rid).anchor_name for rid in names] == list(names.values())


def test_danmaku_handoff_survives_lost_redis_and_sql_acknowledgments(services, monkeypatch, tmp_path):
    from types import SimpleNamespace
    from conftest import _ORIG_INSPECT
    from app import archive_service, danmaku_archive, danmaku_metrics as dm, danmaku_recovery as recovery
    from app import event_ingestion, metrics_runtime, monitoring_jobs
    from app.models import DanmakuReplayCursor
    from app.repositories import live_sessions, live_session_snapshots, monthly, session_15m

    store, _, factory, _ = services
    for module in (archive_service, danmaku_archive, live_sessions, live_session_snapshots, monthly, session_15m):
        monkeypatch.setattr(module, "Session", factory)
    monkeypatch.setattr(session_15m, "inspect", _ORIG_INSPECT)
    for name, db in (("users", 3), ("ranks", 4)):
        monkeypatch.setattr(dm, name, redis.Redis(host="127.0.0.1", port=int(os.environ["VR_CACHE_TEST_REDIS_PORT"]),
                                                 db=db, decode_responses=True))
    monkeypatch.setattr(dm, "PREFIX", store.key("handoff"))
    monkeypatch.setattr(dm, "_started", datetime.datetime(2000, 1, 1))
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
    monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {})
    monkeypatch.setattr(metrics_runtime, "_buckets", {})
    rid = 333337
    start = datetime.datetime(2004, 2, 1, 0)
    sid = LiveSession.start_session(rid, start, "handoff")
    assert sid
    monkeypatch.setitem(runtime_state.CURRENT_SESSIONS, rid, sid)
    monkeypatch.setitem(runtime_state.LAST_STATUS, rid, 1)
    metrics_runtime.start_session(sid, rid, start)

    def message(uid, dm_type=0):
        event_ingestion.MyHandler()._on_danmaku(SimpleNamespace(room_id=rid),
            SimpleNamespace(uid=uid, timestamp=int(start.timestamp()), dm_type=dm_type))

    real_record = dm.record

    def missing_redis_ack(scope, batch):
        real_record(scope, batch)
        raise redis.TimeoutError("lost reply")

    message(11, 1)
    with monkeypatch.context() as fault:
        fault.setattr(dm, "record", missing_redis_ack)
        monitoring_jobs.flush_pending_danmaku_for_room(rid)
    assert runtime_state.DANMAKU_PENDING[rid].monthly["200402"].total == 0
    message(11)
    recovery.capture([rid])
    runtime_state.DANMAKU_RECOVERY_ROOMS.clear()
    recovery.refresh_rooms()
    assert runtime_state.DANMAKU_RECOVERY_ROOMS == {rid}
    message(22)
    monitoring_jobs.flush_pending_danmaku_for_room(rid)
    assert rid not in runtime_state.DANMAKU_PENDING
    LiveSession.close_session_by_id(sid, start + datetime.timedelta(minutes=1))
    assert sid not in archive_service.closed_session_ids(start + datetime.timedelta(days=1))

    def replay():
        recovery.replay(recovery.journal_path(), time.monotonic() + 10)
        recovery.refresh_rooms()

    save = RoomStatsMonthly.add_danmaku_counts
    for phase in ("t", "a"):
        def lost_sql_ack(room, month, counts):
            assert save(room, month, counts)
            return not counts.replay_cursor[0].endswith(":" + phase)

        with monkeypatch.context() as fault:
            fault.setattr(RoomStatsMonthly, "add_danmaku_counts", lost_sql_ack)
            replay()
        assert rid in runtime_state.DANMAKU_RECOVERY_ROOMS
        if phase == "t":
            delivered = []

            def lose_second_token(scope, batch):
                delivered.append(batch.token)
                if len(delivered) == 2:
                    return missing_redis_ack(scope, batch)
                return real_record(scope, batch)

            with monkeypatch.context() as fault:
                fault.setattr(dm, "record", lose_second_token)
                replay()
            assert len(set(delivered)) == 2
    replay()
    assert not runtime_state.DANMAKU_RECOVERY_ROOMS
    assert sid in archive_service.closed_session_ids(start + datetime.timedelta(days=1))
    danmaku_archive._settle(LiveSession, sid, f"session:{sid}")
    with factory() as sql:
        rows = [sql.get(RoomStatsMonthly, (rid, "200402")), sql.get(LiveSession, sid),
                sql.get(LiveSession15mStats, (sid, 0))]
        assert [(r.danmaku_count, r.emoticon_danmaku_count, r.danmaku_user_count) for r in rows] == [(3, 1, 2)] * 3
        assert float(rows[1].danmaku_top1_ratio) == pytest.approx(2 / 3, abs=0.0001)
        assert sql.query(DanmakuReplayCursor).count() == 2
    for scope in (f"session:{sid}", f"month:200402:{rid}"):
        assert dm.ranks.zscore(f"{dm.PREFIX}:rank:{scope}", "11") == 2
        assert dm.ranks.zscore(f"{dm.PREFIX}:rank:{scope}", "22") == 1


@pytest.mark.parametrize("archive_first", [True, False], ids=["archive-first", "settle-first"])
def test_month_end_archive_preserves_earlier_session_duration(services, monkeypatch, archive_first):
    from conftest import _ORIG_INSPECT
    from app import archive_service
    from app.repositories import live_stats, session_duration, tables

    _, engine, Session, midnight = services
    for module in (archive_service, live_stats, tables):
        monkeypatch.setattr(module, "engine", engine)
        monkeypatch.setattr(module, "inspect", _ORIG_INSPECT)
    monkeypatch.setattr(session_duration, "Session", Session)

    room_id = 333333
    start = midnight - datetime.timedelta(minutes=45)
    end = midnight + datetime.timedelta(minutes=5)
    month = month_str(start)
    archive = tables.room_live_stats_table_name(month)
    with Session.begin() as session:
        session.add(RoomLiveStats(room_id=room_id, date=start.date(), duration=4500,
                                  gift=12.5, guard=198, super_chat=30, payer_count=2, steel_coin_count=1))
        broadcast = LiveSession(room_id=room_id, month=month, start_time=start)
        session.add(broadcast)
        session.flush()
        session_id = broadcast.id

    try:
        if archive_first:
            assert archive_service.archive_room_live_stats(month) == 1
        LiveSession.record_duration(session_id, start, end)
        if not archive_first:
            assert archive_service.archive_room_live_stats(month) == 1
        assert archive_service.archive_room_live_stats(month) == 0

        with Session() as session:
            assert session.get(RoomLiveStats, (room_id, start.date())) is None
            assert RoomLiveStats.month_aggregate_for_month(room_id, month, session=session) == (7200, 1)
            assert session.get(RoomLiveStats, (room_id, end.date())).duration == 300
        with TestClient(api_app.app) as http:
            response = http.get("/gift/attention", params={"room_id": room_id, "month": month})
            assert response.status_code == 200
            day, = response.json()["attention"]
            assert [day[k] for k in ("gift", "guard", "super_chat", "payer_count", "steel_coin_count")] == [
                12.5, 198, 30, 2, 1]
    finally:
        with engine.begin() as conn:
            conn.execute(text(f"DROP TABLE IF EXISTS `{archive}`"))


def test_archive_daily_metrics_preserves_ambiguous_days_and_counts_late_payments_once(services, monkeypatch):
    from conftest import _ORIG_INSPECT
    from app import archive_service
    from app.repositories import live_stats, tables

    _, engine, factory, midnight = services
    day = midnight.date() - datetime.timedelta(days=1)
    month = day.strftime("%Y%m")
    for module in (archive_service, tables):
        monkeypatch.setattr(module, "engine", engine)
        monkeypatch.setattr(module, "inspect", _ORIG_INSPECT)
    monkeypatch.setattr(live_stats, "Session", factory)
    archive = tables.ensure_room_live_stats_archive_table(month)
    try:
        with factory.begin() as sql:
            for room in (81, 82, 83):
                sql.add(RoomLiveStats(room_id=room, date=day, gift=5, payer_count=3, steel_coin_count=1))
            sql.flush()
            # A legacy copy could include the same payments. Preserve it for reconciliation.
            sql.execute(text(f"INSERT INTO `{archive}` SELECT * FROM room_live_stats WHERE room_id = 81"))
            # The archive already has independent fields and a newer payer snapshot.
            sql.execute(text(f"INSERT INTO `{archive}` SELECT * FROM room_live_stats WHERE room_id = 82"))
            sql.execute(text(f"UPDATE `{archive}` SET gift=0,steel_coin_count=0,guard=198,payer_count=4 WHERE room_id=82"))
        RoomLiveStats.add_metrics(83, day, gift=2.5, payer_count=4, steel_coin_delta=1)
        assert archive_service.archive_room_live_stats(month) == 1
        assert archive_service.archive_room_live_stats(month) == 0
        with factory() as sql:
            assert sql.get(RoomLiveStats, (81, day)).gift == 5
            assert sql.get(RoomLiveStats, (82, day)) is None
            assert sql.get(RoomLiveStats, (83, day)) is None
            assert sql.execute(text(f"SELECT room_id,gift,guard,payer_count,steel_coin_count FROM `{archive}` "
                                    "WHERE room_id BETWEEN 81 AND 83 ORDER BY room_id")).all() == [
                (81, 5, 0, 3, 1), (82, 5, 198, 4, 1), (83, 7.5, 0, 4, 2)]
    finally:
        with engine.begin() as conn:
            conn.execute(text(f"DROP TABLE IF EXISTS `{archive}`"))


def test_duration_backfill_preview_archive_and_replay(services, monkeypatch):
    from conftest import _ORIG_INSPECT
    from app import archive_service
    from app.backfill import backfill_live_duration as repair
    from app.repositories import live_stats, tables

    store, engine, Session, _ = services
    for module in (repair, archive_service, tables, live_stats):
        monkeypatch.setattr(module, "engine", engine)
        monkeypatch.setattr(module, "inspect", _ORIG_INSPECT)
    monkeypatch.setattr(repair, "Session", Session)
    monkeypatch.setattr(archive_service, "Session", Session)
    monkeypatch.setattr(repair, "CacheStore", lambda: store)
    monkeypatch.setattr(config, "API_CACHE_ENABLED", True)

    start = datetime.datetime(1999, 12, 31, 22)
    resumed = datetime.datetime(2000, 1, 1, 0, 1)
    end = resumed + datetime.timedelta(hours=2)
    day = {"2000-01-01": {"room_live_stats": 7200}}
    ledger = {"days": day, "segment_days": day, "segment_start": resumed.isoformat()}
    with Session.begin() as session:
        session.add_all([
            LiveSession(id=12, room_id=111111, month="199912", start_time=start, end_time=end,
                        duration_valid=1, duration_ledger=json.dumps(ledger)),
            RoomLiveStats(room_id=111111, date=resumed.date(), duration=7200, gift=31),
        ])

    try:
        # Hot and archive hold the same closed ID during a legacy repair.
        with engine.begin() as conn:
            conn.execute(text("CREATE TABLE live_session_199912 LIKE live_session"))
            conn.execute(text("INSERT INTO live_session_199912 SELECT * FROM live_session WHERE id=12"))
        messages = []
        repair.backfill(emit=messages.append)
        assert any("1 场，时长差额 +7260 秒" in line for line in messages)
        with engine.connect() as conn:
            assert not _ORIG_INSPECT(conn).has_table("room_live_stats_199912")
            assert conn.scalar(text("SELECT invalid_live_seconds FROM room_live_stats WHERE date='2000-01-01'")) == 0

        for expected in ("+7260", "+0"):
            messages.clear()
            repair.backfill(apply=True, emit=messages.append)
            assert f"时长差额 {expected} 秒" in messages[-1]
            if expected == "+7260":
                assert archive_service.archive_live_session("199912") == 1
                assert archive_service.archive_room_live_stats("199912") == 1
                assert archive_service.archive_room_live_stats("200001") == 1
        assert {b"199912", b"200001"} <= store.client.smembers(store.key("dirty-months"))
        with Session() as session:
            assert RoomLiveStats.month_aggregate_for_month(111111, "199912", session=session) == (7200, 0)
            assert RoomLiveStats.month_aggregate_for_month([111111], "200001", session=session) == {111111: (7260, 1)}
            assert session.scalar(text("SELECT gift FROM room_live_stats_200001")) == 31
            assert session.scalar(text("SELECT duration FROM room_live_stats_199912")) == 0
    finally:
        with engine.begin() as conn:
            for name in ("live_session_199912", "live_session_15m_stats_199912",
                         "room_live_stats_199912", "room_live_stats_200001"):
                conn.execute(text(f"DROP TABLE IF EXISTS `{name}`"))


def test_paid_gifts_with_shared_rnd_keep_distinct_transactions(services, monkeypatch):
    from dataclasses import replace
    from types import SimpleNamespace

    from conftest import _ORIG_INSPECT

    from app import event_ingestion, metrics_runtime
    from app.blivedm.models.web import GiftMessage
    from app.repositories import payments, session_15m, tables

    _, engine, factory, _ = services
    monkeypatch.setattr(tables, "engine", engine)
    monkeypatch.setattr(tables, "inspect", _ORIG_INSPECT)
    monkeypatch.setattr(session_15m, "inspect", _ORIG_INSPECT)
    monkeypatch.setattr(payments, "Session", factory)
    monkeypatch.setattr(metrics_runtime, "_buckets", {})
    room, session = 3_020_000_011, 211
    monkeypatch.setitem(runtime_state.CURRENT_SESSIONS, room, session)
    when = event_ingestion.now_local().replace(microsecond=0)
    midnight = when.replace(hour=0, minute=0, second=0)
    month = month_str(when)
    with factory.begin() as db:
        db.add(RoomInfo(room_id=room, anchor_name="shared-rnd"))
        db.add(LiveSession(id=session, room_id=room, start_time=midnight, month=month))
    metrics_runtime.start_session(session, room, midnight)
    handler = event_ingestion.MyHandler()
    client = SimpleNamespace(room_id=room)
    first = GiftMessage(
        gift_id=5, gift_name="test", num=1, uname="viewer", uid=1, coin_type="gold",
        total_price=1000, total_coin=1000, tid="txn-one", rnd="shared",
        timestamp=int(when.replace(tzinfo=runtime_state.SHANGHAI).timestamp()),
    )
    second = replace(first, uid=2, tid="txn-two", total_price=2000, total_coin=2000)
    packed = replace(first, pack_occurrence=1)
    without_tid = replace(first, uid=3, tid="")
    for message in (first, second, replace(first, rnd="different"), packed, packed, without_tid, without_tid):
        handler._on_gift(client, message)

    target = metrics_runtime.danmaku_bucket_target(session, when)
    with factory() as db:
        for row in (
            db.get(RoomStatsMonthly, (room, month)),
            db.get(RoomLiveStats, (room, when.date())),
            db.get(LiveSession, session),
            db.get(LiveSession15mStats, (session, target.bucket_index)),
        ):
            assert (row.gift, row.payer_count) == (Decimal("6.0"), 3)
    assert whale_metrics.get_live_whale_metrics(room, month).total_revenue == 6000


def test_paid_events_commit_once_across_late_buckets_and_lost_ack(services, monkeypatch):
    from dataclasses import replace
    from sqlalchemy.exc import OperationalError

    from conftest import _ORIG_INSPECT

    from app import metrics_runtime, redis_metrics
    from app.repositories import payments, session_15m, tables

    store, engine, factory, start = services
    original_inspect = _ORIG_INSPECT
    start = datetime.datetime.combine(datetime.datetime.now(runtime_state.SHANGHAI).date(), datetime.time())
    monkeypatch.setattr(tables, "engine", engine)
    monkeypatch.setattr(tables, "inspect", original_inspect)
    monkeypatch.setattr(session_15m, "inspect", original_inspect)
    monkeypatch.setattr(session_15m, "Session", factory)
    monkeypatch.setattr(payments, "Session", factory)
    monkeypatch.setattr(metrics_runtime, "_buckets", {})
    room, other = 3_000_000_011, 3_000_000_012
    monkeypatch.setattr(runtime_state, "CURRENT_SESSIONS", {room: 41})
    monkeypatch.setattr(runtime_state, "ROOM_IDS", [room, other])
    whale_client = whale_metrics._client
    for rid in (room, other):
        whale_client.delete(*whale_metrics._keys(rid, month_str(start))[:-1])
    with factory.begin() as db:
        db.add(RoomInfo(room_id=room, anchor_name="large-room"))
        db.add(LiveSession(id=41, room_id=room, start_time=start, month=month_str(start)))
    metrics_runtime.start_session(41, room, start)
    metrics_runtime.record_concurrency(41, start + datetime.timedelta(minutes=16), 7)
    when = start + datetime.timedelta(minutes=1)
    target = metrics_runtime.danmaku_bucket_target(41, when)
    assert metrics_runtime.current_bucket_index(41, when) == target.bucket_index == 0

    amount = 100000000000000
    first = payments.Payment.create(room, when, 1, "gift", amount, ("gift:abc:5:0",), target=target)
    payments.persist_payment(first)
    second = payments.Payment.create(room, when, 2, "gift", 100, ("gift:def:9:0", "gift:alias:9:0"),
                                     target=target, blind_count=1, blind_profit=-10)
    original_attach = payments._attach

    def fail_parent(*args):
        original_attach(*args)
        raise OperationalError("attach", {}, RuntimeError("rollback transaction"))

    monkeypatch.setattr(payments, "_attach", fail_parent)
    with pytest.raises(OperationalError):
        payments.persist_payment(second)
    assert not whale_metrics.is_whale_event_recorded(room, month_str(when), second.token)
    monkeypatch.setattr(payments, "_attach", original_attach)

    # Fail after the transaction context has committed to exercise the retry
    # seen by the durable worker rather than a second connection's guess.
    class LostReply:
        @staticmethod
        def begin():
            from contextlib import contextmanager

            @contextmanager
            def transaction():
                with factory.begin() as db:
                    yield db
                raise OperationalError("commit", {}, RuntimeError("commit reply lost"))

            return transaction()

    monkeypatch.setattr(payments, "Session", LostReply)
    with pytest.raises(OperationalError):
        payments.persist_payment(second)
    assert not whale_metrics.is_whale_event_recorded(room, month_str(when), second.token)
    monkeypatch.setattr(payments, "Session", factory)
    assert payments.persist_payment(second)
    assert not payments.persist_payment(replace(second, token=uuid.uuid4().hex, identities=("gift:alias:9:0",)))
    for i in range(10):
        payments.persist_payment(payments.Payment.create(room, when, 2, "gift", 100, (f"gift:small:{i}",), target=target))

    sc = payments.Payment.create(room, when, 2, "super_chat", 2000, ("sc:777",), target=target,
                                 steel=True, sc_log=("viewer", "synthetic"))
    payments.persist_payment(sc)
    assert not payments.persist_payment(replace(sc, token=uuid.uuid4().hex))
    payments.persist_payment(replace(sc, token=uuid.uuid4().hex, identities=("sc:778",)))
    payments.persist_payment(replace(sc, token=uuid.uuid4().hex, room_id=other, target=None))
    metrics_runtime.checkpoint_session(41, start + datetime.timedelta(minutes=17))

    expected = Decimal("100000000001.1")
    with factory() as db:
        assert db.get(RoomStatsMonthly, (room, month_str(when))).gift == expected
        assert db.get(RoomLiveStats, (room, when.date())).gift == expected
        assert db.get(LiveSession, 41).gift == expected
        bucket = db.get(LiveSession15mStats, (41, 0))
        assert (bucket.gift, bucket.payer_count, bucket.blind_box_count, bucket.blind_box_profit) == (
            expected, 2, 1, -10,
        )
        assert db.get(LiveSession15mStats, (41, 1)).gift == 0
        assert db.get(RoomLiveStats, (room, when.date())).steel_coin_count == 1
        assert db.get(RoomLiveStats, (other, when.date())).steel_coin_count == 1
        assert db.query(SuperChatLog).filter_by(room_id=room).count() == 2
    metrics = whale_metrics.get_live_whale_metrics(room, month_str(when))
    assert metrics.total_revenue == amount + 1100 + 4000
    assert redis_metrics._client.smembers("vr:payer:bucket:41:0") == {"1", "2"}
    cache = ApiCache(store)
    cache.refresh_hot(discover=True)
    store.ready()
    report = json.loads(gzip.decompress(store.read(month_str(), "/gift/live_sessions", room)))
    assert report["room_id"] == room and report["sessions"][0]["gift"] == float(expected)
    cache.reader.close()


@pytest.mark.parametrize("legacy_end", [False, True])
def test_restart_after_payment_on_danmaku_placeholder(services, monkeypatch, legacy_end):
    from app import DanmakuCounts, metrics_runtime as metrics
    from app.repositories import payments, session_15m

    _, _, factory, start = services
    monkeypatch.setattr(payments, "Session", factory)
    monkeypatch.setattr(session_15m, "Session", factory)
    monkeypatch.setattr(metrics, "_buckets", {})
    start += datetime.timedelta(hours=12)
    room, sid = 3_040_000_091, 691
    with factory.begin() as db:
        db.add(LiveSession(id=sid, room_id=room, start_time=start, month=month_str(start)))
    metrics.start_session(sid, room, start)
    paid_at = start + datetime.timedelta(minutes=1)
    target = metrics.danmaku_bucket_target(sid, paid_at)
    assert metrics.record_danmaku(sid, start + datetime.timedelta(seconds=30), DanmakuCounts(total=1, normal=1))
    for seconds in (60, 45):
        event = payments.Payment.create(room, start + datetime.timedelta(seconds=seconds), 17, "gift", 5000,
                                        (f"gift:placeholder-{seconds}",), target=target)
        assert payments.persist_payment(event)
    with factory.begin() as db:
        row = db.get(LiveSession15mStats, (sid, 0))
        assert (row.end_time, row.gift, row.danmaku_count) == (paid_at, Decimal("10.0"), 1)
        if legacy_end:
            row.end_time = target.end_time
            # A prior collector could already have written an inverted row in the future bucket.
            db.add(LiveSession15mStats(session_id=sid, room_id=room, month=target.month, bucket_index=1,
                                       start_time=target.end_time, end_time=paid_at, sample_count=1))
    metrics._buckets.clear()
    recovered_at = start + datetime.timedelta(minutes=2)
    metrics.restore_session(sid, room, start, now=recovered_at)
    assert metrics.current_bucket_index(sid) == 0
    assert runtime_state.LAST_LIVE_OBSERVATIONS[sid] == (recovered_at if legacy_end else paid_at)
    sampled_at = recovered_at + datetime.timedelta(seconds=15)
    metrics.record_concurrency(sid, sampled_at, 7)
    metrics.checkpoint_session(sid, sampled_at)
    with factory() as db:
        row = db.get(LiveSession15mStats, (sid, 0))
        assert (row.start_time, row.end_time, row.sample_count, row.gift) == (start, sampled_at, 1, Decimal("10.0"))
        assert db.query(LiveSession15mStats).filter_by(session_id=sid).count() == (2 if legacy_end else 1)


@pytest.mark.parametrize("lost_ack", [False, True])
def test_shutdown_preserves_four_rooms_under_a_real_journal_write_lock(services, monkeypatch, tmp_path, lost_ack):
    import asyncio
    from contextlib import closing
    from app import collection_journal, payment_writer
    from app.repositories import payments

    _, _, factory, start = services
    monkeypatch.setattr(payments, "Session", factory)
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
    rooms = range(3_040_000_100, 3_040_000_104)
    events = [payments.Payment.create(r, start, 29, "gift", 1000, ("gift:shutdown",)) for r in rooms]

    def commit_without_ack(event):
        payments.commit_payment(event)
        raise ConnectionError("lost SQL acknowledgement")

    async def exercise():
        worker = payment_writer.PaymentWriter()
        await worker.start()
        with closing(collection_journal.connect_journal(collection_journal.journal_path())) as lock:
            lock.execute("BEGIN IMMEDIATE")
            with monkeypatch.context() as fault:
                if lost_ack:
                    fault.setattr(payment_writer, "commit_payment", commit_without_ack)
                for event in events:
                    worker.submit_later([event])
                await asyncio.sleep(0)
                await asyncio.wait_for(worker.close(timeout=2, journal_timeout=0.02), timeout=4)
        assert payment_writer._load() == []
        if lost_ack:
            restarted = payment_writer.PaymentWriter()
            await restarted.start()
            assert sum(restarted.pending.values()) == len(events)
            await restarted.close()
            assert payment_writer._load() == []
    asyncio.run(exercise())
    with factory() as db:
        assert [db.get(RoomStatsMonthly, (r, month_str(start))).gift for r in rooms] == [Decimal("1.0")] * 4


@pytest.mark.parametrize("scenario", ["direct", "older_journal", "lost_sql_ack", "slow_sql", "both_journals_locked"])
def test_shutdown_keeps_danmaku_order_across_a_locked_journal(services, monkeypatch, tmp_path, scenario):
    import asyncio
    import sqlite3
    from contextlib import ExitStack, closing
    from app import DanmakuCounts, PendingDanmaku, collection_journal, danmaku_metrics, danmaku_recovery
    from app.repositories import monthly

    store, _, factory, start = services
    room = 2**63 + 79
    month = month_str(start)
    monkeypatch.setattr(monthly, "Session", factory)
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
    monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {})
    monkeypatch.setattr(danmaku_metrics, "PREFIX", store.key("shutdown"))
    for name, index in (("users", 3), ("ranks", 4)):
        client = redis.Redis(host="127.0.0.1", port=int(os.environ["VR_CACHE_TEST_REDIS_PORT"]),
                             db=index, decode_responses=True)
        monkeypatch.setattr(danmaku_metrics, name, client)
    monkeypatch.setattr(danmaku_metrics, "_started", start)

    def batch(uid):
        result = PendingDanmaku()
        result.add(start, DanmakuCounts(total=1, normal=1), None, uid)
        return result

    def sql_total():
        with factory() as db:
            row = db.get(RoomStatsMonthly, (room, month))
            return row.danmaku_count if row else 0

    path = collection_journal.journal_path()
    danmaku_recovery._store_batches([(room, batch(51))] if scenario == "older_journal" else [], True)
    real_save = RoomStatsMonthly.add_danmaku_counts

    def lost_ack(*args):
        assert real_save(*args)
        raise ConnectionError("lost SQL acknowledgement")

    sql_workers = []
    release_sql = threading.Event()

    def slow_sql(*args):
        sql_workers.append(threading.current_thread())
        release_sql.wait(timeout=5)
        return False

    async def exercise():
        danmaku_recovery.start_collection()
        runtime_state.DANMAKU_PENDING[room] = batch(52)
        if scenario == "both_journals_locked":
            collection_journal.save_handoff("danmaku", [])
        with ExitStack() as stack, monkeypatch.context() as fault:
            lock = stack.enter_context(closing(collection_journal.connect_journal(path)))
            lock.execute("BEGIN IMMEDIATE")
            assert danmaku_recovery.schedule_capture(room)
            runtime_state.DANMAKU_PENDING[room] = batch(53)
            held = await asyncio.wait_for(danmaku_recovery.stop_collection(timeout=0.02), timeout=2)
            assert room in held
            if scenario == "lost_sql_ack":
                fault.setattr(RoomStatsMonthly, "add_danmaku_counts", lost_ack)
            if scenario in {"slow_sql", "both_journals_locked"}:
                fault.setattr(config, "JOURNAL_SHUTDOWN_TIMEOUT_SECONDS", 0.5)
            if scenario == "slow_sql":
                fault.setattr(RoomStatsMonthly, "add_danmaku_counts", slow_sql)
            if scenario == "both_journals_locked":
                secondary = stack.enter_context(closing(collection_journal.connect_journal(collection_journal.handoff_path())))
                secondary.execute("BEGIN IMMEDIATE")
            try:
                await asyncio.wait_for(asyncio.to_thread(danmaku_recovery.finish_pending, held), timeout=3)
                if scenario == "slow_sql":
                    assert sql_workers and sql_workers[0].is_alive()
                    with closing(sqlite3.connect(collection_journal.handoff_path())) as secondary:
                        assert secondary.execute("SELECT COUNT(*) FROM handoff").fetchone() == (2,)
            finally:
                release_sql.set()
                for worker in sql_workers:
                    await asyncio.to_thread(worker.join, 2)

    asyncio.run(exercise())
    assert sql_total() == {"direct": 2, "both_journals_locked": 2, "older_journal": 0,
                           "lost_sql_ack": 1, "slow_sql": 0}[scenario]
    if scenario in {"older_journal", "lost_sql_ack", "slow_sql"}:
        # Lose the cleanup after the primary import commits. Repeating import must not append twice.
        with closing(sqlite3.connect(path.with_suffix(".shutdown.sqlite3"))) as secondary:
            secondary.execute("CREATE TRIGGER keep_rows BEFORE DELETE ON handoff BEGIN SELECT RAISE(ABORT,'busy'); END")
            with pytest.raises(sqlite3.IntegrityError):
                collection_journal.restore_handoff()
            secondary.execute("DROP TRIGGER keep_rows")
        collection_journal.restore_handoff()
        collection_journal.restore_handoff()
    expected = 3 if scenario == "older_journal" else 2
    for _ in range(2):
        danmaku_recovery.replay(path, time.monotonic() + 10)
        assert sql_total() == expected
        summary = danmaku_metrics.snapshot(f"month:{month}:{room}")
        assert (int(summary["total"]), int(summary["users"])) == (expected, expected)


def test_real_guard_award_projects_both_shares_once_after_redis_ack_loss(services, monkeypatch):
    from dataclasses import replace

    from app import DanmakuBucketTarget, redis_metrics
    from app.repositories import payments, session_15m, tables
    from conftest import _ORIG_INSPECT

    _, engine, factory, start = services
    monkeypatch.setattr(payments, "Session", factory)
    monkeypatch.setattr(tables, "engine", engine)
    monkeypatch.setattr(tables, "inspect", _ORIG_INSPECT)
    monkeypatch.setattr(session_15m, "inspect", _ORIG_INSPECT)
    at = start + datetime.timedelta(minutes=1)
    month = month_str(at)
    room, sid = 3_040_000_011, 601
    with factory.begin() as db:
        db.add(LiveSession(id=sid, room_id=room, start_time=start, month=month))
    target = DanmakuBucketTarget(sid, room, month, 0, start, start + datetime.timedelta(minutes=15))
    pay = payments.Payment.create(room, at, 7, "guard", 198_000, ("guard:award:601:7",),
                                  whale_shares=((7, 1_900), (8, 196_100)))
    whale_client = whale_metrics._client
    whale_keys = whale_metrics._keys(room, month)
    whale_client.delete(*whale_keys[:-1])
    whale_client.hdel(whale_keys[-1], whale_keys[2])
    write = payments.record_whale_revenue

    def lose_ack(*args, **kwargs):
        write(*args, **kwargs)
        raise redis.ConnectionError("Redis committed before the reply was lost")

    try:
        with monkeypatch.context() as fault:
            fault.setattr(payments, "record_whale_revenue", lose_ack)
            with pytest.raises(redis.ConnectionError):
                payments.persist_payment(pay)
        with factory() as db:
            assert db.get(RoomStatsMonthly, (room, month)).guard == Decimal("198")
        assert payments.persist_payment(pay)
        assert payments.persist_payment(replace(pay, target=target))
        assert payments.persist_payment(replace(pay, target=target))
        assert not payments.persist_payment(replace(pay, token=uuid.uuid4().hex, target=target))
        with factory() as db:
            for row in (db.get(RoomStatsMonthly, (room, month)), db.get(RoomLiveStats, (room, at.date())),
                        db.get(LiveSession, sid), db.get(LiveSession15mStats, (sid, 0))):
                assert (row.guard, row.payer_count) == (Decimal("198"), 2)
        assert whale_client.hgetall(whale_keys[1]) == {b"7": b"1900", b"8": b"196100"}
        assert whale_metrics.get_live_whale_metrics(room, month).total_revenue == 198_000
        assert redis_metrics._client.smembers(f"vr:payer:bucket:{sid}:0") == {"7", "8"}
    finally:
        whale_client.delete(*whale_keys[:-1])


def test_real_permanent_sql_failure_is_quarantined_without_writing_redis(services, monkeypatch, tmp_path):
    import asyncio
    import sqlite3
    from contextlib import closing

    from app import payment_writer, redis_metrics
    from app.repositories import payments

    _, _, factory, start = services
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
    monkeypatch.setattr(payments, "Session", factory)
    room = 3_040_000_021
    month = month_str(start)
    whale_client = whale_metrics._client
    whale_keys = whale_metrics._keys(room, month)
    whale_client.delete(*whale_keys[:-1])
    whale_client.hdel(whale_keys[-1], whale_keys[2])
    bad = payments.Payment.create(room, start, 71, "super_chat", 3000, ("sc:bad",),
                                  steel=True, sc_log=("viewer", "x" * 501))
    good = payments.Payment.create(room, start, 81, "gift", 1000, ("gift:after-error",))

    async def exercise():
        worker = payment_writer.PaymentWriter(workers=1)
        await worker.start()
        try:
            await worker.submit([bad, good])
            await asyncio.wait_for(worker.queues[0].join(), 3)
        finally:
            await worker.close()

    try:
        asyncio.run(exercise())
        with factory() as db:
            monthly = db.get(RoomStatsMonthly, (room, month))
            assert (monthly.gift, monthly.super_chat, monthly.payer_count) == (Decimal("1.0"), 0, 1)
            assert not db.query(SuperChatLog).filter_by(room_id=room).count()
        assert whale_client.hgetall(whale_keys[1]) == {b"81": b"1000"}
        assert redis_metrics._client.smembers(f"vr:payer:month:{month}:{room}") == {"81"}
        with closing(sqlite3.connect(tmp_path / "rooms.danmaku.sqlite3")) as db:
            body, stage, error = db.execute("SELECT event, stage, error_type FROM payment_quarantine").fetchone()
            assert (json.loads(body)["token"], stage, error) == (bad.token, "persist", "DataError")
    finally:
        whale_client.delete(*whale_keys[:-1])


@pytest.mark.parametrize("restart", [False, True])
def test_payment_amounts_and_history_progress_during_redis_outage(services, monkeypatch, tmp_path, restart):
    import asyncio
    import sqlite3
    from contextlib import closing
    from dataclasses import replace
    from types import SimpleNamespace

    import fakeredis

    from app import DanmakuBucketTarget, api_cache, collection_journal, danmaku_metrics, payment_writer, redis_metrics
    from app.models import PaymentReceipt
    from app.repositories import payments, session_15m, tables
    from conftest import _ORIG_INSPECT

    store, engine, factory, _ = services
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
    monkeypatch.setattr(payments, "Session", factory)
    monkeypatch.setattr(tables, "engine", engine)
    monkeypatch.setattr(tables, "inspect", _ORIG_INSPECT)
    monkeypatch.setattr(session_15m, "inspect", _ORIG_INSPECT)
    monkeypatch.setattr(config, "API_CACHE_ENABLED", True)
    monkeypatch.setattr(api_cache, "_pending_history", set())
    monkeypatch.setattr(api_app.app.state, "api_cache", SimpleNamespace(store=store), raising=False)
    server = fakeredis.FakeServer()
    payers = fakeredis.FakeRedis(server=server, db=0, decode_responses=True)
    whales = fakeredis.FakeRedis(server=server, db=1, decode_responses=True)
    monkeypatch.setattr(redis_metrics, "_client", payers)
    monkeypatch.setattr(whale_metrics, "_client", whales)

    room, other, session_id = 2**64 - 3, 2**64 - 2, 711
    at = datetime.datetime(2006, 3, 1, 0, 1)
    month, target_month = "200603", "200602"
    payers.set("vr:steel:room-cutover", at.strftime("%Y%m%d"))
    start = at - datetime.timedelta(minutes=5)
    target = DanmakuBucketTarget(session_id, room, target_month, 0, start, start + datetime.timedelta(minutes=15))
    with factory.begin() as db:
        db.add(LiveSession(id=session_id, room_id=room, start_time=start, month=target_month))

    first = payments.Payment.create(room, at, 101, "super_chat", 2000, ("sc:first",),
                                    steel=True, sc_log=("viewer", "first"))
    attachment = replace(first, target=target)
    following = payments.Payment.create(room, at, 102, "gift", 3500, ("gift:next",), target=target)
    other_room = payments.Payment.create(other, at, 201, "super_chat", 7000, ("sc:other",),
                                         steel=True, sc_log=("viewer", "other"))
    duplicate = replace(first, token=uuid.uuid4().hex)
    redis_entered = threading.Event()
    fail_attempt = threading.Event()
    redis_failed = threading.Event()
    redis_ready = threading.Event()
    history_ready = threading.Event()
    history_commits = []
    projected = []
    register = payments.register_payer
    notify = payments.notify_history_change
    mark_history = store.mark_history_changed

    def fail_redis(room_id, sid, bucket, uids, *args, **kwargs):
        if not redis_ready.is_set():
            redis_entered.set()
            assert fail_attempt.wait(5)
            redis_failed.set()
            raise redis.ConnectionError("injected payer Redis outage")
        projected.append((room_id, sid, uids))
        return register(room_id, sid, bucket, uids, *args, **kwargs)

    def observe_history(changed_month, *, defer_redis):
        # A separate connection sees the committed amount and later the committed metric counts.
        with factory() as db:
            row = db.get(RoomStatsMonthly, (room, month))
            parent = db.get(LiveSession, session_id)
            history_commits.append((changed_month, row.super_chat, row.payer_count, parent.super_chat))
        notify(changed_month, defer_redis=defer_redis)

    def fail_history(changed_month):
        if not history_ready.is_set():
            raise AssertionError("payment stages must leave the DB2 I/O to the cache builder")
        return mark_history(changed_month)

    def fail_coverage(*_):
        raise AssertionError("cold danmaku coverage must not contact Redis from the payment thread")

    monkeypatch.setattr(payments, "register_payer", fail_redis)
    monkeypatch.setattr(payments, "notify_history_change", observe_history)
    monkeypatch.setattr(store, "mark_history_changed", fail_history)
    monkeypatch.setattr(danmaku_metrics.ranks, "get", fail_coverage)

    async def exercise():
        worker = payment_writer.PaymentWriter(workers=1, capacity=1)
        await worker.start()
        try:
            async with asyncio.timeout(6):
                await worker.submit([first])
                assert await asyncio.to_thread(redis_entered.wait, 3)
                assert history_commits == [(month, Decimal("2"), 0, Decimal("0"))]
                # An attachment for this very receipt can commit while Redis is still waiting.
                await worker.submit([attachment])
                await worker.queues[0].join()
                assert history_commits[-2:] == [(month, Decimal("2"), 0, Decimal("2")),
                                                (target_month, Decimal("2"), 0, Decimal("2"))]
                fail_attempt.set()
                assert await asyncio.to_thread(redis_failed.wait, 2)
                await worker.submit([following])
                await worker.submit([other_room])
                await worker.submit([duplicate])
                await worker.queues[0].join()

            assert worker.pending == {room: 3, other: 1}
            assert worker.metrics_queues[0].qsize() <= 1
            with closing(sqlite3.connect(collection_journal.journal_path())) as db:
                assert db.execute("SELECT COUNT(*),COUNT(metrics_shard) FROM payment_work").fetchone() == (4, 4)
            with factory() as db:
                main = db.get(RoomStatsMonthly, (room, month))
                peer = db.get(RoomStatsMonthly, (other, month))
                assert (main.gift, main.super_chat, main.payer_count) == (Decimal("3.5"), Decimal("2"), 0)
                assert (peer.super_chat, peer.payer_count) == (Decimal("7"), 0)
                assert db.get(PaymentReceipt, duplicate.token) is None
                receipt = db.get(PaymentReceipt, first.token)
                assert (receipt.metrics_pending, receipt.attachment_metrics_pending) == (1, 1)
            assert len(history_commits) == 6
            assert api_cache._pending_history == {month, target_month}
            assert not projected
            history_ready.set()
            api_cache._flush_history_notifications(store)
            revisions = {key: store.history_revision(key) for key in (month, target_month)}
            assert all(revisions.values())

            if restart:
                await asyncio.wait_for(worker.close(timeout=0.03), timeout=2)
                assert not collection_journal.handoff_path().exists()
                assert len(payment_writer._load()) == 4
                worker = payment_writer.PaymentWriter(workers=3, capacity=1)
                await worker.start()
                assert worker.pending == {room: 3, other: 1}
            redis_ready.set()
        finally:
            fail_attempt.set()
            redis_ready.set()
            await worker.close(timeout=5)

        assert not worker.pending
        assert payment_writer._load() == []
        assert len(history_commits) == 12
        api_cache._flush_history_notifications(store)
        assert all(store.history_revision(key) != revision for key, revision in revisions.items())

    try:
        asyncio.run(exercise())
        assert [(sid, uids) for rid, sid, uids in projected if rid == room] == [
            (None, (101,)), (session_id, (101,)), (session_id, (102,)),
        ]
        with factory() as db:
            for row in (db.get(RoomStatsMonthly, (room, month)), db.get(LiveSession, session_id),
                        db.get(LiveSession15mStats, (session_id, 0))):
                assert (row.gift, row.super_chat, row.payer_count) == (Decimal("3.5"), Decimal("2"), 2)
            assert db.execute(text(
                "SELECT room_id,gift,super_chat,payer_count,steel_coin_count FROM room_live_stats_200603 ORDER BY room_id"
            )).all() == [(room, Decimal("3.5"), Decimal("2"), 2, 1), (other, Decimal("0"), Decimal("7"), 1, 1)]
            assert db.scalar(text("SELECT COUNT(*) FROM super_chat_log_200603")) == 2
            for event in (first, following, other_room):
                receipt = db.get(PaymentReceipt, event.token)
                assert (receipt.metrics_pending, receipt.attachment_metrics_pending) == (0, 0)
        assert payers.smembers(f"vr:payer:bucket:{session_id}:0") == {"101", "102"}
        assert payers.smembers(f"vr:steel:20060301:{room}") == {"101"}
        assert whale_metrics.get_live_whale_metrics(room, month).total_revenue == 5500
        assert whale_metrics.get_live_whale_metrics(other, month).total_revenue == 7000
    finally:
        payers.close()
        whales.close()
        with engine.begin() as db:
            db.execute(text("DROP TABLE IF EXISTS room_live_stats_200603, super_chat_log_200603"))


def test_real_payment_takes_session_lock_before_the_day_row(services, monkeypatch):
    from sqlalchemy import event as sql_event

    from app import DanmakuBucketTarget
    from app.repositories import payments

    _, engine, factory, start = services
    monkeypatch.setattr(payments, "Session", factory)
    at_session_lock = threading.Event()
    target = DanmakuBucketTarget(1, 111111, month_str(start), 0, start, start + datetime.timedelta(minutes=15))
    payment = payments.Payment.create(111111, start, 17, "gift", 1000, ("gift:lock-order",), target=target)

    def observe(_conn, _cursor, statement, _parameters, _context, _many):
        if statement.startswith("SELECT id FROM live_session WHERE") and "FOR UPDATE" in statement:
            at_session_lock.set()

    sql_event.listen(engine, "before_cursor_execute", observe)
    try:
        with ThreadPoolExecutor(max_workers=1) as workers:
            with engine.begin() as duration:
                duration.execute(text("SELECT id FROM live_session WHERE id=1 FOR UPDATE"))
                future = workers.submit(payments.persist_payment, payment)
                assert at_session_lock.wait(3)
                duration.execute(text("UPDATE room_live_stats SET duration=duration+5 WHERE room_id=111111"))
            assert future.result(timeout=5)
        with factory() as db:
            assert db.get(RoomLiveStats, (111111, start.date())).duration == 3605
            assert db.get(LiveSession, 1).gift == Decimal("13.5")
    finally:
        sql_event.remove(engine, "before_cursor_execute", observe)


def test_real_memory_budget_counts_exact_staged_hash_size(services):
    store, _, _, _ = services
    month = month_str()
    values = {f"/gift/entry:uid:{i}": b"xx" for i in range(50)}
    values["/gift/entry"] = b"x" * 150_000
    store.publish(month, values, store.clock())
    generation = store.client.get(store.key(f"month:{month}"))
    actual = store.client.memory_usage(generation, samples=0)
    store.max_bytes = 2 * actual - 1
    from app.api_cache_store import CacheUnavailable

    with pytest.raises(CacheUnavailable, match="memory budget"):
        store.publish(month, values, store.clock())
    assert store.client.get(store.key(f"month:{month}")) == generation
    assert list(store.client.scan_iter(match=store.key("generation:*"))) == [generation]
    assert int(store.client.get(store.key("bytes"))) == actual


def test_cross_month_archive_receipts_survive_redis_failure_and_late_payment(services, monkeypatch):
    from conftest import _ORIG_INSPECT
    from app import archive_service, metric_archive_retention, redis_metrics, whale_archive
    from app.models.recovery import MetricArchiveReceipt
    from app.repositories import payments, session_15m, tables
    from app.redis_retention import ARCHIVED_DETAIL_SECONDS

    _, engine, factory, _ = services
    for module in (archive_service, payments, metric_archive_retention):
        monkeypatch.setattr(module, "Session", factory)
    for module in (archive_service, tables, whale_archive):
        monkeypatch.setattr(module, "engine", engine)
    for module in (archive_service, tables, session_15m):
        monkeypatch.setattr(module, "inspect", _ORIG_INSPECT)
    room, sid = 3_010_000_001, 97
    first = datetime.datetime(2006, 1, 31, 23, 55)
    after = datetime.datetime(2006, 2, 1, 0, 1)
    archive_tables = ("live_session_200601", "live_session_15m_stats_200601", "room_live_stats_200602")
    whale_keys = whale_metrics._keys(room, "200602")
    whale_metrics._client.delete(*whale_keys[:-1])
    whale_metrics._client.hdel(whale_keys[-1], whale_keys[2])
    from app import DanmakuBucketTarget

    target = DanmakuBucketTarget(sid, room, "200601", 0, first, first + datetime.timedelta(minutes=15))
    with factory.begin() as db:
        # Historical events route to month tables. Close recently to allow late writes inside the TTL.
        ended_at = datetime.datetime.now(runtime_state.SHANGHAI).replace(tzinfo=None, microsecond=0) - datetime.timedelta(days=1)
        db.add(LiveSession(id=sid, room_id=room, start_time=first, month="200601", end_time=ended_at))
    try:
        payments.persist_payment(payments.Payment.create(room, after, 1, "gift", 1500, ("xm:initial",), target=target))
        assert archive_service.archive_live_session("200601", session_ids=(sid,)) == 1
        daily = f"vr:payer:day:{after:%Y%m%d}:{room}"
        month_key = f"vr:payer:month:{after:%Y%m}:{room}"
        session_key, bucket_key = f"vr:payer:session:{sid}", f"vr:payer:bucket:{sid}:0"
        with factory() as db:
            original = db.get(MetricArchiveReceipt, bucket_key).archived_at
            assert db.get(MetricArchiveReceipt, daily).pending == 1
        assert archive_service.archive_live_session("200601", session_ids=(sid,)) == 0

        expire = redis_metrics.expire_archived
        with monkeypatch.context() as outage:
            def fail(*_):
                raise redis.ConnectionError("archive acknowledgment lost")

            outage.setattr(redis_metrics, "expire_archived", fail)
            metric_archive_retention.refresh_retention()
        with factory() as db:
            assert db.get(MetricArchiveReceipt, bucket_key).archived_at == original
            assert db.get(MetricArchiveReceipt, bucket_key).pending == 1
        assert redis_metrics.expire_archived is expire
        metric_archive_retention.refresh_retention()
        for key in (daily, month_key):
            assert ARCHIVED_DETAIL_SECONDS - 60 < redis_metrics._client.ttl(key) <= ARCHIVED_DETAIL_SECONDS
        deadline = int(ended_at.replace(tzinfo=runtime_state.SHANGHAI).timestamp()) + 3 * 86400
        for key in (session_key, bucket_key):
            assert redis_metrics._client.expiretime(key) == deadline
        before = redis_metrics._client.expiretime(daily)
        metric_archive_retention.refresh_retention()
        assert redis_metrics._client.expiretime(daily) == before

        late = payments.Payment.create(room, after, 2, "gift", 100, ("xm:late",), target=target)
        payments.persist_payment(late)
        payments.persist_payment(late)
        assert redis_metrics._client.ttl(bucket_key) == -1
        metric_archive_retention.refresh_retention()
        assert redis_metrics._client.scard(bucket_key) == 2
        with engine.connect() as connection:
            for table in archive_tables:
                assert connection.scalar(text(f"SELECT gift FROM `{table}` WHERE room_id=:room"), {"room": room}) == Decimal("1.6")
        new_target = DanmakuBucketTarget(
            sid, room, "200601", 1, target.end_time, target.end_time + datetime.timedelta(minutes=15),
        )
        new_payment = payments.Payment.create(room, new_target.start_time, 2, "gift", 200,
                                              ("xm:late-new-bucket",), target=new_target)
        payments.persist_payment(new_payment)
        new_bucket_key = f"vr:payer:bucket:{sid}:1"
        with factory() as db:
            receipt = db.get(MetricArchiveReceipt, new_bucket_key)
            assert (receipt.kind, receipt.revision, receipt.pending) == ("payer", 1, 1)
            assert db.execute(text(
                "SELECT gift, payer_count FROM live_session_15m_stats_200601 "
                "WHERE session_id=:sid AND bucket_index=1"
            ), {"sid": sid}).one() == (Decimal("0.2"), 1)
        assert redis_metrics._client.ttl(new_bucket_key) == -1
        metric_archive_retention.refresh_retention()
        assert redis_metrics._client.expiretime(new_bucket_key) == deadline
        assert redis_metrics._client.expiretime(bucket_key) == deadline
        assert whale_archive.archive_whale_month("200602") == 1
        before = whale_metrics._client.ttl(whale_metrics._keys(room, "200602")[2])
        assert ARCHIVED_DETAIL_SECONDS - 60 < before <= ARCHIVED_DETAIL_SECONDS
        assert whale_archive.archive_whale_month("200602") == 0
    finally:
        whale_metrics._client.delete(*whale_keys[:-1])
        whale_metrics._client.hdel(whale_keys[-1], whale_keys[2])
        with engine.begin() as db:
            for table in archive_tables:
                db.execute(text(f"DROP TABLE IF EXISTS `{table}`"))


def test_integrated_session_checkpoint_restart_and_api_snapshots(services, monkeypatch):
    from conftest import _ORIG_INSPECT
    from app import metrics_runtime as metrics
    from app.repositories import live_sessions, session_15m

    store, _, factory, start = services
    room = 48321
    monkeypatch.setattr(live_sessions, "Session", factory)
    monkeypatch.setattr(session_15m, "Session", factory)
    monkeypatch.setattr(session_15m, "inspect", _ORIG_INSPECT)
    monkeypatch.setattr(metrics, "restore_session_payers", lambda *_: None)
    monkeypatch.setattr(metrics, "_buckets", {})
    monkeypatch.setattr(metrics, "_failed_writes", {})
    monkeypatch.setattr(runtime_state, "CONCURRENCY_CACHE", {})
    sid = LiveSession.start_session(room, start, "WS integral")
    assert sid
    monkeypatch.setattr(runtime_state, "CURRENT_SESSIONS", {room: sid})
    monkeypatch.setattr(runtime_state, "LAST_STATUS", {room: 1})
    metrics.start_session(sid, room, start, integrated=True)

    def at(sec):
        return start + datetime.timedelta(seconds=sec)

    # One WS value crosses the 15m boundary, the second remains fresh at shutdown.
    metrics.observe_concurrency(sid, at(895), 100, websocket=True)
    metrics.observe_concurrency(sid, at(905), 200, websocket=True)
    metrics.checkpoint_session(sid, at(910))
    metrics.checkpoint_session(sid, at(910))
    metrics._buckets.clear()
    metrics.restore_session(sid, room, start, now=at(920))
    assert metrics.concurrency_snapshot(room, sid, at(920)) == (2000 / 15, 200, None)
    metrics.observe_concurrency(sid, at(922), 50, websocket=True)
    metrics.pause_concurrency(sid, at(927))
    assert metrics.concurrency_snapshot(room, sid, at(930)) == (112.5, 200, None)
    metrics.checkpoint_session(sid, at(927))
    with factory() as sql:
        assert sql.get(LiveSession, sid).concurrency_integrated == 1
        rows = sql.query(LiveSession15mStats).filter_by(session_id=sid).order_by(LiveSession15mStats.bucket_index)
        assert [(r.sample_count, r.concurrency_area_ms, r.concurrency_covered_ms,
                 r.avg_concurrency, r.max_concurrency) for r in rows] == [
            (1, 500000, 5000, 100, 100), (2, 1750000, 15000, 116.67, 200)]
    cache = ApiCache(store)
    try:
        cache.refresh_hot(discover=True)
        cache.store.ready()
        body = json.loads(gzip.decompress(store.read(month_str(), LIVE_SESSIONS_WITH_STATS_CACHE_PATH, room)))
        row, = body["sessions"]
        assert (row["avg_concurrency"], row["max_concurrency"], row["current_concurrency"]) == (112.5, 200, None)
        assert [b["avg_concurrency"] for b in row["stats_15m"]] == [100, 116.67]
        monkeypatch.setattr(config, "API_CACHE_ENABLED", False)
        with TestClient(api_app.app) as client:
            direct = client.get("/gift/live_sessions", params={"room_id": room, "month": month_str(), "stats_15m": 1})
        assert direct.status_code == 200
        assert direct.json()["sessions"] == [row]
    finally:
        cache.reader.close()
    metrics.flush_session(sid, at(927))
    LiveSession.close_session_by_id(sid, at(927))
    with factory() as sql:
        closed = sql.get(LiveSession, sid)
        assert (closed.avg_concurrency, closed.max_concurrency, closed.end_time) == (112.5, 200, at(927))


def test_retention_upgrades_old_deadlines_and_seals_late_hot_bucket(services, monkeypatch, request):
    from collections import Counter

    from app import DanmakuBucketTarget, DanmakuCounts, SenderBatch, danmaku_metrics as dm
    from app import metric_archive_retention, redis_metrics
    from app.models.recovery import MetricArchiveReceipt
    from app.repositories import session_15m

    store, _, factory, _ = services
    port = int(os.environ["VR_CACHE_TEST_REDIS_PORT"])
    for module, field, db in ((dm, "users", 3), (dm, "ranks", 4), (redis_metrics, "_client", 0)):
        monkeypatch.setattr(module, field, redis.Redis(host="127.0.0.1", port=port, db=db, decode_responses=True))
    monkeypatch.setattr(dm, "PREFIX", store.key("danmaku"))
    monkeypatch.setattr(session_15m, "Session", factory)
    monkeypatch.setattr(metric_archive_retention, "Session", factory)
    now = datetime.datetime.now(runtime_state.SHANGHAI).replace(microsecond=0)
    end = (now - datetime.timedelta(hours=12)).replace(tzinfo=None)
    month = end.strftime("%Y%m")
    sid, rid = 987654321, 387654321
    scope = f"session:{sid}"
    old_at = now.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    bucket_start = end - datetime.timedelta(hours=1)
    monkeypatch.setattr(dm, "_started", bucket_start)
    detail = dm.Scope(scope, bucket_start)
    assert dm.record(detail, SenderBatch(Counter({1: 1}), "first")).total == 1
    old_deadline = int(now.timestamp()) + 30 * 86400
    user = f"{dm.PREFIX}:users:{scope}"
    summary = f"{dm.PREFIX}:summary:{scope}"
    for client, key, state in ((dm.users, user, user + ":state"), (dm.ranks, f"{dm.PREFIX}:rank:{scope}", summary)):
        client.hset(dm._retention_key(), state, "first")
        client.expireat(key, old_deadline)
        client.expireat(state, old_deadline)

    month_key = f"vr:payer:month:200501:{rid}"
    session_key = f"vr:payer:session:{sid}"
    payer = redis_metrics._client
    for key in (month_key, session_key):
        payer.sadd(key, 1)
    payer.hset(redis_metrics._RECEIPTS, month_key, old_deadline)
    payer.expireat(month_key, old_deadline)
    request.addfinalizer(lambda: payer.delete(month_key, session_key))
    request.addfinalizer(lambda: payer.hdel(redis_metrics._RECEIPTS, month_key, session_key))
    with factory.begin() as db:
        db.add(LiveSession(id=sid, room_id=rid, start_time=bucket_start, end_time=end, month=month,
                           payer_count=1, danmaku_count=1, danmaku_status="archived"))
        for key, kind in ((month_key, "payer"), (scope, "ranked")):
            db.add(MetricArchiveReceipt(scope=key, kind=kind, revision=1, archived_at=old_at, pending=0))

    deadline = int(end.replace(tzinfo=runtime_state.SHANGHAI).timestamp()) + 3 * 86400
    metric_archive_retention.refresh_retention()
    assert payer.expiretime(month_key) == int(now.timestamp()) + 3 * 86400
    assert payer.expiretime(session_key) == dm.users.expiretime(user) == dm.ranks.expiretime(summary) == deadline

    target = DanmakuBucketTarget(sid, rid, month, 1, bucket_start, bucket_start + datetime.timedelta(minutes=15))
    bucket = dm.Scope(f"bucket:{sid}:1", bucket_start, ranked=False)
    audience = dm.record(bucket, SenderBatch(Counter({2: 1}), "late"))
    assert LiveSession15mStats.add_danmaku_counts(target, DanmakuCounts(total=1, normal=1, audience=audience))
    metric_archive_retention.refresh_retention()
    assert dm.users.expiretime(f"{dm.PREFIX}:users:{bucket.key}") == deadline
    with factory() as db:
        assert db.get(MetricArchiveReceipt, bucket.key).pending == 0


@pytest.mark.parametrize(("prior_revision", "age_days"), [(0, 1), (1, 1), (1, 4)])
def test_daily_retention_uses_original_archive_time(services, monkeypatch, request, prior_revision, age_days):
    from app import metric_archive_retention, redis_metrics
    from app.models.recovery import MetricArchiveReceipt

    _, _, factory, _ = services
    client = redis.Redis(host="127.0.0.1", port=int(os.environ["VR_CACHE_TEST_REDIS_PORT"]), db=0)
    monkeypatch.setattr(redis_metrics, "_client", client)
    monkeypatch.setattr(metric_archive_retention, "Session", factory)
    archived = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0) - datetime.timedelta(days=age_days)
    stamp = int(archived.timestamp())
    old_deadline = stamp + 30 * 86400
    global_steel = "vr:steel:20050401"
    scopes = ("vr:payer:day:20050401:98765", "vr:steel:20050401:98765", global_steel)
    events = global_steel + ":events"
    collecting = "vr:payer:day:20050402:98765"
    request.addfinalizer(lambda: client.delete(*scopes, events, collecting))
    request.addfinalizer(lambda: client.hdel(redis_metrics._RECEIPTS, *scopes))
    client.sadd(collecting, 1)
    client.hset(events, "first", 1)
    client.expireat(events, old_deadline)
    with factory.begin() as db:
        if prior_revision:
            db.add(MetricArchiveReceipt(scope="policy:session-month-72h", kind="policy", revision=1,
                                        archived_at=archived.replace(tzinfo=None), pending=0))
        for key in scopes:
            client.sadd(key, 1)
            client.hset(redis_metrics._RECEIPTS, key, old_deadline)
            client.expireat(key, old_deadline)
            db.add(MetricArchiveReceipt(scope=key, kind="payer", revision=1,
                                        archived_at=archived.replace(tzinfo=None), pending=0))

    for _ in range(2):
        metric_archive_retention.refresh_retention()
        expected = stamp + 3 * 86400 if age_days < 3 else -2
        assert all(client.expiretime(key) == expected for key in (*scopes, events))
        assert client.ttl(collecting) == -1
    with factory() as db:
        for key in scopes:
            receipt = db.get(MetricArchiveReceipt, key)
            assert (receipt.archived_at, receipt.pending) == (archived.replace(tzinfo=None), 0)
