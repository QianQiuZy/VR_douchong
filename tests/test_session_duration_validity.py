import asyncio
import datetime
import json
import logging
from contextlib import contextmanager
from types import SimpleNamespace

import pytest
from sqlalchemy import MetaData, create_engine, event
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from app import (
    api_cache,
    database,
    metrics_runtime,
    monitoring_jobs,
    room_lifecycle,
    room_lock_events,
    runtime_state,
)
from app.blivedm.clients.ws_base import WebSocketClientBase
from app.event_ingestion import MyHandler
from app.models import LiveSession, LiveSession15mStats, RoomLiveStats
from app.repositories import live_sessions, live_stats, session_15m, session_duration

ROOM = 21756924
START = datetime.datetime(2026, 10, 2, 12).astimezone().replace(tzinfo=None)


@pytest.fixture
def duration_state(monkeypatch):
    engine = create_engine("sqlite://")
    LiveSession.__table__.create(engine)
    LiveSession15mStats.__table__.create(engine)
    RoomLiveStats.__table__.create(engine)
    factory = sessionmaker(bind=engine)
    for module in (live_sessions, live_stats, session_15m, session_duration):
        monkeypatch.setattr(module, "Session", factory)
    for module in (live_stats, session_duration):
        monkeypatch.setattr(module, "is_current_month", lambda month: month == "202610")
    for name in ("CURRENT_SESSIONS", "LAST_STATUS", "STREAM_STARTS", "LIVE_INFO",
                 "PENDING_SESSION_ENDS", "CONCURRENCY_CACHE", "LOCKED_ROOM_UNTIL",
                 "INVALID_DURATION_SESSIONS", "FORCED_OFFLINE_AT", "ROOM_UIDS"):
        monkeypatch.setattr(runtime_state, name, {})
    monkeypatch.setattr(runtime_state, "GUARD_FANS_QUEUE", asyncio.Queue())
    monkeypatch.setattr(runtime_state, "ATTENTION_QUEUE", asyncio.Queue())
    monkeypatch.setattr(metrics_runtime, "_buckets", {})
    monkeypatch.setattr(room_lifecycle, "flush_session", lambda *args: None)
    monkeypatch.setattr(monitoring_jobs, "flush_pending_danmaku_for_room", lambda *args: None)
    dependencies = room_lifecycle.LifecycleDependencies(
        monitoring_jobs._record_stream_segment, lambda *args: None,
        lambda *args: (None, None), lambda: START,
        lambda room: asyncio.sleep(0), lambda room: asyncio.sleep(0),
    )
    monkeypatch.setattr(room_lock_events, "_lifecycle_dependencies", lambda: dependencies)
    monkeypatch.setattr(monitoring_jobs, "lifecycle_dependencies", lambda: dependencies)
    yield factory, dependencies, engine
    engine.dispose()


def start_live(start=START):
    session_id = LiveSession.start_session(ROOM, start, "test")
    runtime_state.CURRENT_SESSIONS[ROOM] = session_id
    runtime_state.STREAM_STARTS[ROOM] = start
    runtime_state.LAST_STATUS[ROOM] = 1
    return session_id


def command(kind, when):
    payload = {"cmd": kind, "send_time": int(when.timestamp() * 1000),
               "roomid" if kind == "WARNING" else "room_id": ROOM}
    if kind == "ROOM_LOCK":
        payload["expire"] = (when + datetime.timedelta(seconds=60)).strftime("%Y-%m-%d %H:%M:%S")
    return payload


def dispatch(payload):
    client = WebSocketClientBase.__new__(WebSocketClientBase)
    client._room_id = ROOM
    MyHandler().handle(client, payload)


def totals(factory):
    with factory() as session:
        return RoomLiveStats.month_aggregate_for_month(ROOM, "202610", session=session)


def poll(monkeypatch, now, status, start=None):
    class Response:
        status = 200

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def json(self, **kwargs):
            row = {"room_id": ROOM, "uid": 1, "live_status": status,
                   "live_time": int((start or now).timestamp()), "title": "new"}
            return {"data": {"by_room_ids": {str(ROOM): row}}}

    class Session:
        def get(self, *args, **kwargs):
            return Response()

    async def stop(seconds):
        raise asyncio.CancelledError

    runtime_state.ROOM_UIDS[ROOM] = 1
    monkeypatch.setattr(runtime_state, "aiohttp_session", Session())
    monkeypatch.setattr(monitoring_jobs.room_config, "get_room_ids", lambda: [ROOM])
    monkeypatch.setattr(monitoring_jobs, "_now", lambda: now)
    monkeypatch.setattr(monitoring_jobs, "init_concurrency_cache", lambda *args: None)
    monkeypatch.setattr(monitoring_jobs.asyncio, "sleep", stop)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(monitoring_jobs.monitor_all_rooms_status())


def test_start_log_once_per_broadcast_segment(duration_state, monkeypatch, caplog):
    caplog.set_level("INFO", logger=monitoring_jobs.__name__)
    start = START.replace(hour=15, minute=34, second=33)
    observed = start + datetime.timedelta(seconds=3)
    poll(monkeypatch, observed, 1, start)
    session_id = runtime_state.CURRENT_SESSIONS[ROOM]
    poll(monkeypatch, observed + datetime.timedelta(seconds=3), 1, start)

    # A restart attaching to the same live segment must not announce a new start.
    runtime_state.LAST_STATUS.clear()
    runtime_state.CURRENT_SESSIONS.clear()
    runtime_state.STREAM_STARTS.clear()
    poll(monkeypatch, observed + datetime.timedelta(seconds=6), 1, start)

    ended = start + datetime.timedelta(minutes=10)
    poll(monkeypatch, ended, 0)
    resumed = ended + datetime.timedelta(seconds=60)
    poll(monkeypatch, resumed + datetime.timedelta(seconds=3), 1, resumed)
    poll(monkeypatch, resumed + datetime.timedelta(seconds=6), 1, resumed)
    assert runtime_state.CURRENT_SESSIONS[ROOM] == session_id
    assert [(level, message) for name, level, message in caplog.record_tuples
            if name == monitoring_jobs.__name__ and "直播间开播" in message] == [
        (logging.INFO, f"[{ROOM}] 直播间开播，开播时间2026-10-02 15:34:33"),
        (logging.INFO, f"[{ROOM}] 直播间开播，开播时间2026-10-02 15:45:33"),
    ]


def test_only_status_api_changes_ordinary_broadcast_state(duration_state, monkeypatch):
    import aiohttp

    from app.live_client import AuthenticatedLiveClient

    async def connected_client():
        async with aiohttp.ClientSession() as session:
            client = AuthenticatedLiveClient(ROOM, session=session)
        client._room_id = ROOM
        client._websocket = SimpleNamespace(closed=False)
        client._health_authenticated = True
        return client

    client = asyncio.run(connected_client())
    monkeypatch.setattr(runtime_state, "ROOM_CLIENTS", {ROOM: client})
    poll(monkeypatch, START, 0)
    handler = MyHandler()
    handler.handle(client, {"cmd": "LIVE", "roomid": ROOM, "live_time": int(START.timestamp())})
    assert runtime_state.LAST_STATUS[ROOM] == 0
    assert ROOM not in runtime_state.CURRENT_SESSIONS

    poll(monkeypatch, START, 1)
    session_id = runtime_state.CURRENT_SESSIONS[ROOM]
    assert runtime_state.STREAM_STARTS[ROOM] == START
    ended = START + datetime.timedelta(minutes=1)
    handler.handle(client, {"cmd": "PREPARING", "roomid": str(ROOM), "send_time": int(ended.timestamp() * 1000)})
    assert runtime_state.LAST_STATUS[ROOM] == 1
    assert ROOM not in runtime_state.PENDING_SESSION_ENDS
    poll(monkeypatch, ended + datetime.timedelta(seconds=15), 0)
    assert runtime_state.LAST_STATUS[ROOM] == 0
    assert runtime_state.PENDING_SESSION_ENDS[ROOM] == ended
    assert runtime_state.CURRENT_SESSIONS[ROOM] == session_id


@pytest.mark.parametrize("outcome", ["same", "offline", "restart", "180s", "181s"])
def test_ws_boundaries_need_https_and_preserve_grace(duration_state, monkeypatch, outcome):
    from app import event_ingestion

    factory, _, _ = duration_state
    now = START
    ts = int(START.replace(tzinfo=runtime_state.SHANGHAI).timestamp())
    handler = MyHandler()
    client = SimpleNamespace(room_id=ROOM, health_snapshot=lambda: {"authenticated": True, "connected_at": 1})
    monkeypatch.setattr(runtime_state, "ROOM_CLIENTS", {ROOM: client})
    monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {})
    monkeypatch.setattr(event_ingestion, "now_local", lambda: now)
    monkeypatch.setattr(monitoring_jobs.room_config, "get_room_ids", lambda: [ROOM])
    candidates = {}
    writes = []
    monkeypatch.setattr(event_ingestion, "persist_payment", writes.append)

    def signal(cmd, second):
        nonlocal now
        now = START + datetime.timedelta(seconds=second)
        handler.handle(client, {"cmd": cmd, "roomid": str(ROOM), "live_time": ts + second,
                                "send_time": (ts + second) * 1000})

    def events(uid, second):
        when = START + datetime.timedelta(seconds=second)
        handler._on_danmaku(client, SimpleNamespace(timestamp=ts + second, uid=uid))
        handler._record_payment(client, when, uid, "gift", 1000)

    def observe(second, start):
        nonlocal now
        now = START + datetime.timedelta(seconds=second)
        info = {"uid": 1234, "room_id": ROOM, "live_status": int(start is not None),
                "live_time": ts + start if start is not None else 0}
        monitoring_jobs._observe_room_status(ROOM, info, None, candidates, detail=False)

    # This instance joined an existing broadcast, without receiving its LIVE.
    observe(0, 0)
    sid = runtime_state.CURRENT_SESSIONS[ROOM]
    observe(15, 0)
    events(1, 16)
    signal("PREPARING", 18)
    signal("PREPARING", 19)  # Repeated notification must preserve the first end.
    events(2, 19)
    assert runtime_state.LAST_STATUS[ROOM] == 1
    assert ROOM not in runtime_state.PENDING_SESSION_ENDS
    assert set(runtime_state.DANMAKU_PENDING[ROOM].senders[sid].counts) == {1}
    if outcome == "offline":
        observe(30, None)
        observe(210, None)
        with factory() as sql:
            assert sql.get(LiveSession, sid).end_time == START + datetime.timedelta(seconds=18)
        assert set(runtime_state.DANMAKU_PENDING[ROOM].senders[sid].counts) == {1}
        assert [e.uid for e in writes if e.target] == [1]
        return

    signal("LIVE", 20)
    events(3, 21)
    signal("PREPARING", 22)  # Entire short broadcast between HTTPS observations.
    events(4, 23)
    if outcome == "same":
        observe(30, 0)  # Original broadcast continues. Exclude only the WS-only broadcast.
        assert runtime_state.CURRENT_SESSIONS[ROOM] == sid
        assert set(runtime_state.DANMAKU_PENDING[ROOM].senders[sid].counts) == {1, 2, 4}
        assert [e.uid for e in writes if e.target] == [1, 2, 4]
        assert not runtime_state.PENDING_SESSION_ENDS
    else:
        restart = {"restart": 25, "180s": 198, "181s": 199}[outcome]
        signal("LIVE", restart)
        events(5, restart + 1)
        observe(restart + 5, restart)
        assert runtime_state.STREAM_STARTS[ROOM] == START + datetime.timedelta(seconds=restart)
        assert ROOM not in runtime_state.WS_EVENT_BUFFERS
        observe(restart + 20, restart)
        current = runtime_state.CURRENT_SESSIONS[ROOM]
        assert (current == sid) == (outcome != "181s")
        assert runtime_state.STREAM_STARTS[ROOM] == START + datetime.timedelta(seconds=restart)
        assert [e.uid for e in writes if e.target] == [1, 5]
        assert writes[-1].target.session_id == current
        assert writes[-1].token == writes[-2].token
        expected = {1, 5} if current == sid else {5}
        assert set(runtime_state.DANMAKU_PENDING[ROOM].senders[current].counts) == expected
        assert totals(factory)[0] == 18
    assert not runtime_state.WS_EVENT_BUFFERS


@pytest.mark.parametrize("kind", ["WARNING", "CUT_OFF", "ROOM_LOCK"])
def test_invalid_session_and_quick_new_broadcast(duration_state, monkeypatch, kind):
    factory, _, _ = duration_state
    session_id = start_live()
    punished = START + datetime.timedelta(hours=3)
    payload = command(kind, punished)
    dispatch(payload)
    dispatch(payload)
    assert totals(factory) == (0 if kind == "WARNING" else 10800, 0)
    if kind == "WARNING":
        # WARNING leaves the same broadcast active until a real offline transition.
        assert runtime_state.LAST_STATUS[ROOM] == 1
        assert runtime_state.CURRENT_SESSIONS[ROOM] == session_id
        with factory() as session:
            assert session.get(LiveSession, session_id).end_time is None
        ended = punished + datetime.timedelta(hours=1)
        poll(monkeypatch, ended, 0)
    else:
        ended = punished
    assert runtime_state.CURRENT_SESSIONS[ROOM] == session_id
    assert runtime_state.PENDING_SESSION_ENDS[ROOM] == ended
    with factory() as session:
        row = session.get(LiveSession, session_id)
        assert row.duration_valid == 0
        assert row.end_time is None

    # A real status poll resumes the same ID, with a new valid broadcast segment.
    restarted = ended + datetime.timedelta(seconds=61)
    poll(monkeypatch, restarted, 1)
    new_session = runtime_state.CURRENT_SESSIONS[ROOM]
    assert new_session == session_id
    end = restarted + datetime.timedelta(hours=2)
    poll(monkeypatch, end, 0)
    poll(monkeypatch, end + datetime.timedelta(seconds=181), 0)
    assert totals(factory) == (int((end - START).total_seconds()), 1)
    with factory() as session:
        assert session.get(LiveSession, new_session).duration_valid == 1


@pytest.mark.parametrize("kind", ["WARNING", "CUT_OFF", "ROOM_LOCK"])
def test_warning_in_resumed_broadcast_preserves_previous_healthy_segments(duration_state, kind):
    factory, dependencies, _ = duration_state
    healthy = start_live()
    room_lifecycle.finish_live_session(ROOM, START + datetime.timedelta(hours=1), dependencies)
    unhealthy_start = START + datetime.timedelta(hours=2)
    unhealthy = start_live(unhealthy_start)
    interrupted = unhealthy_start + datetime.timedelta(hours=2)
    room_lifecycle.defer_live_session_finish(ROOM, interrupted, dependencies)
    with factory.begin() as session:
        row = session.get(RoomLiveStats, (ROOM, START.date()))
        row.gift, row.guard, row.super_chat = 11, 12, 13
        row.payer_count, row.steel_coin_count = 14, 15
    assert totals(factory) == (10800, 1)
    resumed = interrupted + datetime.timedelta(seconds=30)
    assert room_lifecycle.resume_interrupted_session(ROOM, resumed, resumed) == unhealthy
    dispatch(command(kind, resumed + datetime.timedelta(hours=1)))
    assert totals(factory) == (10800 if kind == "WARNING" else 14400, 1)
    if kind == "WARNING":
        room_lifecycle.defer_live_session_finish(ROOM, resumed + datetime.timedelta(hours=2), dependencies)
    assert totals(factory) == (18000 if kind == "WARNING" else 14400, 1)
    with factory() as session:
        assert session.get(LiveSession, healthy).duration_valid == 1
        ledger = json.loads(session.get(LiveSession, unhealthy).duration_ledger)
        assert ledger["days"] == {"2026-10-02": {"room_live_stats": 7200}}
        assert ledger["segment_days"] == {}
        row = session.get(RoomLiveStats, (ROOM, START.date()))
        assert (row.gift, row.guard, row.super_chat, row.payer_count, row.steel_coin_count) == (11, 12, 13, 14, 15)


def test_warning_validity_survives_process_state_loss(duration_state):
    factory, dependencies, _ = duration_state
    session_id = start_live()
    dispatch(command("WARNING", START + datetime.timedelta(hours=1)))
    runtime_state.CURRENT_SESSIONS.clear()
    runtime_state.INVALID_DURATION_SESSIONS.clear()
    runtime_state.STREAM_STARTS.clear()
    assert start_live() == session_id
    assert runtime_state.INVALID_DURATION_SESSIONS[ROOM] == session_id
    room_lifecycle.defer_live_session_finish(ROOM, START + datetime.timedelta(hours=4), dependencies)
    assert totals(factory) == (14400, 0)
    assert ROOM in runtime_state.PENDING_SESSION_ENDS


def test_segment_ledger_survives_recovery_and_prevents_recounting(duration_state):
    factory, _, _ = duration_state
    session_id = start_live()
    ended = START + datetime.timedelta(hours=2)
    LiveSession.record_duration(session_id, START, ended)
    LiveSession.record_duration(session_id, START, ended)
    assert totals(factory) == (7200, 1)
    runtime_state.CURRENT_SESSIONS.clear()
    assert start_live() == session_id
    # A delayed warning sent before offline revokes the recovered segment once.
    dispatch(command("WARNING", ended - datetime.timedelta(seconds=30)))
    dispatch(command("WARNING", ended - datetime.timedelta(seconds=30)))
    assert totals(factory) == (7200, 0)


@pytest.mark.parametrize("kind", ["CUT_OFF", "ROOM_LOCK"])
def test_stale_live_poll_after_forced_offline_cannot_start_valid_session(duration_state, monkeypatch, kind):
    factory, _, _ = duration_state
    start_live()
    ended = START + datetime.timedelta(hours=2)
    dispatch(command(kind, ended))
    poll(monkeypatch, ended + datetime.timedelta(seconds=61), 1, START)
    assert ROOM in runtime_state.CURRENT_SESSIONS
    assert runtime_state.LAST_STATUS[ROOM] == 0
    assert totals(factory) == (7200, 0)
    with factory() as session:
        assert session.query(LiveSession).count() == 1


@pytest.mark.parametrize("archived", [False, True])
def test_cross_month_revocation_from_hot_or_archived_days(duration_state, monkeypatch, archived):
    factory, _, engine = duration_state
    dirty_months = []
    monkeypatch.setattr(api_cache, "invalidate_history", dirty_months.append)
    table = RoomLiveStats.__table__.to_metadata(MetaData(), name="room_live_stats_202609")
    table.indexes.clear()
    table.create(engine)
    monkeypatch.setattr(session_duration, "ensure_room_live_stats_archive_table", lambda month: f"room_live_stats_{month}")
    # First record September's part while it is still the current month.
    monkeypatch.setattr(session_duration, "is_current_month", lambda month: True)
    start = datetime.datetime(2026, 9, 30, 21).astimezone().replace(tzinfo=None)
    session_id = start_live(start)
    midnight = datetime.datetime(2026, 10, 1).astimezone().replace(tzinfo=None)
    LiveSession.record_duration(session_id, start, midnight)
    monkeypatch.setattr(session_duration, "is_current_month", lambda month: month == "202610")
    LiveSession.record_duration(session_id, midnight, midnight + datetime.timedelta(hours=3))
    if archived:
        with factory.begin() as session:
            values = dict(session.execute(RoomLiveStats.__table__.select()).mappings().all()[0])
            session.execute(table.insert().values(**values))
            session.execute(RoomLiveStats.__table__.delete().where(RoomLiveStats.date == start.date()))
    dispatch(command("WARNING", midnight + datetime.timedelta(hours=4)))
    with factory() as session:
        assert all(row.duration == 0 for row in session.query(RoomLiveStats).all())
        september = session.execute(table.select()).one()
        assert (september.duration, september.invalid_live_seconds) == (0, 10800)
    assert totals(factory) == (10800, 0)
    assert "202609" in dirty_months


@pytest.mark.parametrize("kind", ["WARNING", "CUT_OFF", "ROOM_LOCK"])
@pytest.mark.parametrize("changes", [{"roomid": 99, "room_id": 99}, {"send_time": "bad"}, {"send_time": 1}])
def test_unrelated_malformed_or_stale_event_keeps_duration_valid(duration_state, kind, changes):
    factory, dependencies, _ = duration_state
    session_id = start_live()
    dispatch(command(kind, START + datetime.timedelta(hours=1)) | changes)
    room_lifecycle.finish_live_session(ROOM, START + datetime.timedelta(hours=2), dependencies)
    assert totals(factory) == (7200, 1)
    with factory() as session:
        assert session.get(LiveSession, session_id).duration_valid == 1


def test_warning_while_offline_does_not_penalize_next_broadcast(duration_state):
    factory, dependencies, _ = duration_state
    dispatch(command("WARNING", START))
    start_live(START + datetime.timedelta(seconds=30))
    room_lifecycle.finish_live_session(ROOM, START + datetime.timedelta(hours=2, seconds=30), dependencies)
    assert totals(factory) == (7200, 1)


@pytest.mark.parametrize("sent_before_end", [True, False])
def test_warning_in_grace_uses_server_time_to_identify_active_broadcast(duration_state, sent_before_end):
    factory, dependencies, _ = duration_state
    session_id = start_live()
    ended = START + datetime.timedelta(hours=2)
    room_lifecycle.defer_live_session_finish(ROOM, ended, dependencies)
    sent = ended + datetime.timedelta(seconds=-1 if sent_before_end else 1)
    dispatch(command("WARNING", sent))
    assert totals(factory) == (7200, 0 if sent_before_end else 1)
    with factory() as session:
        assert session.get(LiveSession, session_id).duration_valid == (0 if sent_before_end else 1)
    assert ROOM in runtime_state.PENDING_SESSION_ENDS


def test_schema_upgrade_adds_duration_state_to_hot_and_existing_archives(monkeypatch):
    names = ["live_session", "live_session_202609"]
    statements = []

    class Inspector:
        def get_table_names(self):
            return names

        def get_columns(self, name):
            return [{"name": column.name} for column in LiveSession.__table__.columns
                    if column.name not in {"duration_valid", "duration_ledger"}]

    class Connection:
        def execute(self, statement):
            statements.append(str(statement))

    class Engine:
        @contextmanager
        def begin(self):
            yield Connection()

    monkeypatch.setattr(database, "engine", Engine())
    monkeypatch.setattr(database, "inspect", lambda engine: Inspector())
    database.ensure_runtime_schema()
    assert statements == [
        f"ALTER TABLE `{table}` ADD COLUMN `{column}` {ddl}"
        for table in names
        for column, ddl in (("duration_valid", "INT NOT NULL DEFAULT 1"), ("duration_ledger", "TEXT NULL"))
    ]


def test_duration_revocation_is_atomic_on_write_failure(duration_state):
    factory, _, engine = duration_state
    session_id = start_live()
    LiveSession.record_duration(session_id, START, START + datetime.timedelta(hours=2))

    def fail_update(conn, cursor, statement, parameters, context, executemany):
        if statement.startswith("UPDATE room_live_stats"):
            raise SQLAlchemyError("isolated failure")

    event.listen(engine, "before_cursor_execute", fail_update)
    try:
        with pytest.raises(SQLAlchemyError):
            LiveSession.invalidate_duration(session_id)
    finally:
        event.remove(engine, "before_cursor_execute", fail_update)
    assert totals(factory) == (7200, 1)
    with factory() as session:
        assert session.get(LiveSession, session_id).duration_valid == 1
        assert json.loads(session.get(LiveSession, session_id).duration_ledger)["days"] == {
            "2026-10-02": {"room_live_stats": 7200}
        }
    LiveSession.invalidate_duration(session_id)
    assert totals(factory) == (7200, 0)


def test_failed_warning_in_grace_is_retried_when_start_cache_is_empty(duration_state):
    factory, dependencies, engine = duration_state
    start_live()
    ended = START + datetime.timedelta(hours=2)
    room_lifecycle.defer_live_session_finish(ROOM, ended, dependencies)

    def fail_update(conn, cursor, statement, parameters, context, executemany):
        if statement.startswith("UPDATE room_live_stats"):
            raise SQLAlchemyError("isolated failure")

    event.listen(engine, "before_cursor_execute", fail_update)
    try:
        with pytest.raises(SQLAlchemyError):
            dispatch(command("WARNING", ended - datetime.timedelta(seconds=1)))
    finally:
        event.remove(engine, "before_cursor_execute", fail_update)
    assert ROOM not in runtime_state.STREAM_STARTS
    room_lifecycle.finish_expired_live_sessions(ended + datetime.timedelta(seconds=181), dependencies)
    assert totals(factory) == (7200, 0)
    assert ROOM not in runtime_state.CURRENT_SESSIONS


def test_warning_at_2030_offline_at_2100_resume_at_2101_keeps_session_id(duration_state, monkeypatch):
    factory, _, _ = duration_state
    started = START.replace(hour=20)
    session_id = start_live(started)
    dispatch(command("WARNING", started + datetime.timedelta(minutes=30)))
    stopped = started + datetime.timedelta(hours=1)
    poll(monkeypatch, stopped, 0)
    resumed = stopped + datetime.timedelta(minutes=1)
    poll(monkeypatch, resumed, 1)
    assert runtime_state.CURRENT_SESSIONS[ROOM] == session_id
    assert runtime_state.STREAM_STARTS[ROOM] == resumed
    end = resumed + datetime.timedelta(hours=2)
    poll(monkeypatch, end, 0)
    poll(monkeypatch, end + datetime.timedelta(seconds=181), 0)
    assert totals(factory) == (10860, 1)
    with factory() as session:
        row = session.get(LiveSession, session_id)
        assert session.query(LiveSession).count() == 1
        assert row.start_time == started
        assert row.end_time == end
        assert row.duration_valid == 1
        ledger = json.loads(row.duration_ledger)
        assert ledger["days"] == {"2026-10-02": {"room_live_stats": 7200}}
        assert ledger["segment_start"] == resumed.isoformat()


@pytest.mark.parametrize("kind", ["WARNING", "CUT_OFF", "ROOM_LOCK"])
@pytest.mark.parametrize("gap", [180, 181])
def test_punished_broadcast_honors_inclusive_grace_boundary(duration_state, monkeypatch, kind, gap):
    factory, _, _ = duration_state
    session_id = start_live()
    ended = START + datetime.timedelta(hours=1)
    dispatch(command(kind, ended))
    if kind == "WARNING":
        poll(monkeypatch, ended, 0)
    restarted = ended + datetime.timedelta(seconds=gap)
    poll(monkeypatch, restarted, 1)
    new_id = runtime_state.CURRENT_SESSIONS[ROOM]
    assert (new_id == session_id) is (gap == 180)
    with factory() as session:
        assert session.get(LiveSession, session_id).end_time == (None if gap == 180 else ended)
    end = restarted + datetime.timedelta(hours=2)
    poll(monkeypatch, end, 0)
    poll(monkeypatch, end + datetime.timedelta(seconds=181), 0)
    assert totals(factory) == (10800 + (180 if gap == 180 else 0), 1)


@pytest.mark.parametrize("kind", ["WARNING", "CUT_OFF", "ROOM_LOCK"])
def test_grace_resume_after_restart_restores_segment_validity(duration_state, monkeypatch, kind):
    factory, _, _ = duration_state
    session_id = start_live()
    ended = START + datetime.timedelta(hours=2)
    dispatch(command(kind, ended))
    if kind == "WARNING":
        poll(monkeypatch, ended, 0)
    for name in ("CURRENT_SESSIONS", "INVALID_DURATION_SESSIONS", "STREAM_STARTS",
                 "PENDING_SESSION_ENDS", "FORCED_OFFLINE_AT", "LAST_STATUS", "LIVE_INFO"):
        getattr(runtime_state, name).clear()
    restarted = ended + datetime.timedelta(seconds=61)
    poll(monkeypatch, restarted, 1)
    assert runtime_state.CURRENT_SESSIONS[ROOM] == session_id
    assert ROOM not in runtime_state.INVALID_DURATION_SESSIONS
    end = restarted + datetime.timedelta(hours=2)
    poll(monkeypatch, end, 0)
    poll(monkeypatch, end + datetime.timedelta(seconds=181), 0)
    assert totals(factory) == (14461, 1)
    with factory() as session:
        assert session.query(LiveSession).count() == 1


def test_second_warning_revokes_only_its_own_segment_in_same_id(duration_state, monkeypatch):
    factory, _, _ = duration_state
    session_id = start_live()
    stopped = START + datetime.timedelta(hours=2)
    poll(monkeypatch, stopped, 0)
    healthy_start = stopped + datetime.timedelta(seconds=30)
    poll(monkeypatch, healthy_start, 1)
    dispatch(command("WARNING", healthy_start + datetime.timedelta(minutes=30)))
    dispatch(command("WARNING", healthy_start + datetime.timedelta(minutes=40)))
    stopped = healthy_start + datetime.timedelta(hours=1)
    poll(monkeypatch, stopped, 0)
    resumed = stopped + datetime.timedelta(seconds=30)
    poll(monkeypatch, resumed, 1)
    stopped = resumed + datetime.timedelta(hours=1)
    poll(monkeypatch, stopped, 0)
    assert totals(factory) == (14460, 1)
    # This is a delayed warning from the just-ended third segment.
    dispatch(command("WARNING", stopped - datetime.timedelta(seconds=1)))
    dispatch(command("WARNING", stopped - datetime.timedelta(seconds=1)))
    assert totals(factory) == (14460, 1)
    poll(monkeypatch, stopped + datetime.timedelta(seconds=181), 0)
    with factory() as session:
        assert session.query(LiveSession).count() == 1
        row = session.get(LiveSession, session_id)
        assert row.duration_valid == 0
        assert json.loads(row.duration_ledger)["days"] == {"2026-10-02": {"room_live_stats": 7200}}


def test_resume_failure_keeps_invalid_segment_and_grace_for_retry(duration_state):
    factory, dependencies, engine = duration_state
    session_id = start_live()
    ended = START + datetime.timedelta(hours=1)
    dispatch(command("WARNING", ended - datetime.timedelta(seconds=1)))
    room_lifecycle.defer_live_session_finish(ROOM, ended, dependencies)
    resumed = ended + datetime.timedelta(seconds=30)

    def fail_update(conn, cursor, statement, parameters, context, executemany):
        if statement.startswith("UPDATE live_session"):
            raise SQLAlchemyError("isolated failure")

    event.listen(engine, "before_cursor_execute", fail_update)
    try:
        with pytest.raises(SQLAlchemyError):
            room_lifecycle.resume_interrupted_session(ROOM, resumed, resumed)
    finally:
        event.remove(engine, "before_cursor_execute", fail_update)
    assert runtime_state.PENDING_SESSION_ENDS[ROOM] == ended
    assert runtime_state.INVALID_DURATION_SESSIONS[ROOM] == session_id
    with factory() as session:
        assert session.get(LiveSession, session_id).duration_valid == 0
    assert room_lifecycle.resume_interrupted_session(ROOM, resumed, resumed) == session_id
    assert ROOM not in runtime_state.INVALID_DURATION_SESSIONS


def test_normal_grace_merge_retains_all_healthy_segments_and_excludes_gaps(duration_state, monkeypatch):
    factory, _, _ = duration_state
    session_id = start_live()
    ended = START + datetime.timedelta(hours=1)
    poll(monkeypatch, ended, 0)
    resumed = ended + datetime.timedelta(seconds=180)
    poll(monkeypatch, resumed, 1)
    assert runtime_state.CURRENT_SESSIONS[ROOM] == session_id
    ended = resumed + datetime.timedelta(hours=1)
    poll(monkeypatch, ended, 0)
    poll(monkeypatch, ended + datetime.timedelta(seconds=181), 0)
    assert totals(factory) == (7200, 1)


@pytest.mark.parametrize("kind", ["WARNING", "CUT_OFF", "ROOM_LOCK"])
def test_late_old_event_cannot_revoke_resumed_segment_after_state_loss(duration_state, monkeypatch, kind):
    factory, _, _ = duration_state
    session_id = start_live()
    ended = START + datetime.timedelta(hours=1)
    dispatch(command("WARNING", ended - datetime.timedelta(seconds=1)))
    poll(monkeypatch, ended, 0)
    resumed = ended + datetime.timedelta(seconds=30)
    poll(monkeypatch, resumed, 1)
    # Lose transient caches before the next status poll restores the current start.
    runtime_state.CURRENT_SESSIONS.clear()
    runtime_state.STREAM_STARTS.clear()
    dispatch(command(kind, ended - datetime.timedelta(seconds=1)))
    assert ROOM not in runtime_state.INVALID_DURATION_SESSIONS
    assert ROOM not in runtime_state.LOCKED_ROOM_UNTIL
    end = resumed + datetime.timedelta(hours=2)
    poll(monkeypatch, end, 0)
    poll(monkeypatch, end + datetime.timedelta(seconds=181), 0)
    assert totals(factory) == (10830, 1)
    with factory() as session:
        assert session.query(LiveSession).count() == 1
        assert session.get(LiveSession, session_id).duration_valid == 1


def test_legacy_ledger_without_segment_keys_can_resume_without_recounting(duration_state, monkeypatch):
    factory, _, _ = duration_state
    session_id = start_live()
    ended = START + datetime.timedelta(hours=2)
    poll(monkeypatch, ended, 0)
    with factory.begin() as session:
        row = session.get(LiveSession, session_id)
        ledger = json.loads(row.duration_ledger)
        row.duration_ledger = json.dumps({"days": ledger["days"], "end": ledger["end"]})
    resumed = ended + datetime.timedelta(seconds=30)
    poll(monkeypatch, resumed, 1)
    dispatch(command("WARNING", resumed + datetime.timedelta(minutes=30)))
    stopped = resumed + datetime.timedelta(hours=2)
    poll(monkeypatch, stopped, 0)
    poll(monkeypatch, stopped + datetime.timedelta(seconds=181), 0)
    assert totals(factory) == (14400, 1)


@pytest.mark.parametrize("gap", [180, 181, 7200])
def test_cold_restart_checks_broadcast_identity_before_attaching_metrics(duration_state, gap):
    from app import bootstrap

    factory, deps, _ = duration_state
    sid = start_live()
    observed = START + datetime.timedelta(minutes=38)
    info = {"live_status": 1, "live_time": int(START.timestamp()), "title": "A"}
    assert monitoring_jobs._apply_room_status(ROOM, info, observed)
    # Even a later shutdown must persist the poll timestamp, not shutdown time.
    bootstrap._flush_active_metrics(observed + datetime.timedelta(minutes=1))
    with factory() as sql:
        ledger = json.loads(sql.get(LiveSession, sid).duration_ledger)
        assert ledger["last_live_at"] == observed.isoformat()
    for state in (runtime_state.CURRENT_SESSIONS, runtime_state.STREAM_STARTS,
                  runtime_state.LAST_STATUS, runtime_state.LAST_LIVE_OBSERVATIONS):
        state.clear()
    start_b = observed + datetime.timedelta(seconds=gap)
    recovered_at = start_b + datetime.timedelta(minutes=10)
    for invalid in (0, None, int((recovered_at + datetime.timedelta(days=1)).timestamp())):
        assert not monitoring_jobs._apply_room_status(ROOM, dict(info, live_time=invalid), recovered_at)
        assert ROOM not in runtime_state.CURRENT_SESSIONS

    assert monitoring_jobs._apply_room_status(ROOM, dict(info, live_time=int(start_b.timestamp()), title="B"), recovered_at)
    new_id = runtime_state.CURRENT_SESSIONS[ROOM]
    target = metrics_runtime.danmaku_bucket_target(new_id, start_b + datetime.timedelta(minutes=1))
    assert target is not None
    with factory() as sql:
        old = sql.get(LiveSession, sid)
        if gap <= 180:
            assert new_id == sid and old.end_time is None
            assert target.bucket_index == 2
            assert json.loads(old.duration_ledger)["segment_start"] == start_b.isoformat()
        else:
            assert new_id != sid and old.end_time == observed
            assert sql.get(LiveSession, new_id).start_time == start_b
            assert target.bucket_index == 0 and target.start_time == start_b
    room_lifecycle.finish_live_session(ROOM, recovered_at, deps)
    assert totals(factory)[0] == 38 * 60 + 10 * 60


def test_cold_restart_keeps_resumed_segment_and_its_original_buckets(duration_state):
    factory, deps, _ = duration_state
    sid = start_live()
    end = START + datetime.timedelta(minutes=40)
    room_lifecycle.defer_live_session_finish(ROOM, end, deps)
    second = end + datetime.timedelta(seconds=150)
    # The process returns late but the actual restart occurred inside the grace window.
    for state in (runtime_state.CURRENT_SESSIONS, runtime_state.STREAM_STARTS,
                  runtime_state.LAST_STATUS, runtime_state.PENDING_SESSION_ENDS):
        state.clear()
    info = {"live_status": 1, "live_time": int(second.timestamp())}
    now = second + datetime.timedelta(hours=1)
    assert monitoring_jobs._apply_room_status(ROOM, info, now)
    assert runtime_state.CURRENT_SESSIONS[ROOM] == sid
    runtime_state.LAST_STATUS.clear()
    runtime_state.CURRENT_SESSIONS.clear()
    runtime_state.LAST_LIVE_OBSERVATIONS.clear()
    runtime_state.STREAM_STARTS.clear()
    assert monitoring_jobs._apply_room_status(ROOM, info, now)
    assert runtime_state.STREAM_STARTS[ROOM] == second
    room_lifecycle.finish_live_session(ROOM, now, deps)
    assert totals(factory)[0] == 100 * 60


def test_cold_restart_retries_failed_close_before_accepting_new_session(duration_state, monkeypatch):
    factory, _, _ = duration_state
    sid = start_live()
    runtime_state.CURRENT_SESSIONS.clear()
    runtime_state.STREAM_STARTS.clear()
    runtime_state.LAST_STATUS.clear()
    start_b = START + datetime.timedelta(hours=2)
    info = {"live_status": 1, "live_time": int(start_b.timestamp())}

    def fail_close(*args):
        raise SQLAlchemyError("temporary close failure")

    with monkeypatch.context() as failure:
        failure.setattr(LiveSession, "close_session_by_id", fail_close)
        with pytest.raises(SQLAlchemyError):
            monitoring_jobs._apply_room_status(ROOM, info, start_b)
    assert runtime_state.LAST_STATUS.get(ROOM) != 1
    with factory() as sql:
        assert sql.query(LiveSession).count() == 1
        assert sql.get(LiveSession, sid).end_time is None
    assert monitoring_jobs._apply_room_status(ROOM, info, start_b)
    assert runtime_state.CURRENT_SESSIONS[ROOM] != sid
    with factory() as sql:
        assert sql.get(LiveSession, sid).end_time == START


@pytest.mark.parametrize("gap", [180, 181])
def test_stale_first_live_time_corrected_while_room_stays_live(duration_state, gap):
    factory, deps, _ = duration_state
    sid = start_live()
    observed = START + datetime.timedelta(minutes=18)
    runtime_state.LAST_LIVE_OBSERVATIONS[sid] = observed
    LiveSession.checkpoint_live_observations()
    runtime_state.LAST_LIVE_OBSERVATIONS.clear()
    runtime_state.CURRENT_SESSIONS.clear()
    runtime_state.LAST_STATUS.clear()
    runtime_state.STREAM_STARTS.clear()
    resumed = observed + datetime.timedelta(seconds=gap)
    now = resumed + datetime.timedelta(minutes=20)
    stale = {"live_status": 1, "live_time": int(START.timestamp())}
    corrected = dict(stale, live_time=int(resumed.timestamp()))
    assert monitoring_jobs._apply_room_status(ROOM, stale, now)
    assert runtime_state.LAST_LIVE_OBSERVATIONS[sid] == observed
    # A second cached batch now appears to put A beyond B's real start.
    assert monitoring_jobs._apply_room_status(ROOM, stale, now)
    assert monitoring_jobs._apply_room_status(ROOM, corrected, now)
    current = runtime_state.event_session(ROOM)
    assert current and (current == sid) == (gap == 180)
    bucket = metrics_runtime.danmaku_bucket_target(current, resumed + datetime.timedelta(seconds=1))
    assert bucket and bucket.bucket_index == (1 if gap == 180 else 0)
    assert not monitoring_jobs._apply_room_status(ROOM, stale, now)
    with factory() as sql:
        assert sql.get(LiveSession, sid).end_time == (None if gap == 180 else observed)
    room_lifecycle.finish_live_session(ROOM, now, deps)
    assert totals(factory)[0] == 38 * 60


@pytest.mark.parametrize("elapsed", [180, 181])
def test_startup_inventory_reconciles_explicit_offline_at_last_observation(duration_state, elapsed, monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import Mock
    from app import event_ingestion

    factory, _, _ = duration_state
    sid = start_live()
    last_seen = START + datetime.timedelta(minutes=17)
    runtime_state.LAST_LIVE_OBSERVATIONS[sid] = last_seen
    LiveSession.checkpoint_live_observations()
    for state in (runtime_state.CURRENT_SESSIONS, runtime_state.LAST_LIVE_OBSERVATIONS,
                  runtime_state.LAST_STATUS, runtime_state.STREAM_STARTS):
        state.clear()
    assert LiveSession.open_room_ids([ROOM, ROOM + 1]) == {ROOM}
    runtime_state.RECOVERING_ROOMS.add(ROOM)
    assert monitoring_jobs._apply_room_status(ROOM, {"live_status": 0}, last_seen + datetime.timedelta(seconds=elapsed))
    assert ROOM not in runtime_state.RECOVERING_ROOMS
    assert runtime_state.event_session(ROOM) is None
    client = SimpleNamespace(room_id=ROOM)
    handler = MyHandler()
    assert handler._event_target(ROOM, last_seen) is None
    captured = Mock()
    monkeypatch.setattr(event_ingestion, "persist_payment", captured)
    for method in ("add_values_by_id", "add_values_by_room_open", "find_open_session"):
        monkeypatch.setattr(LiveSession, method, Mock(side_effect=AssertionError("offline session write")))
    handler._record_gift(client, "test", 1, 1000, event_time=last_seen)
    captured.assert_called_once()
    event = captured.call_args.args[0]
    assert (event.room_id, event.event_time, event.coins) == (ROOM, last_seen, 1000)
    assert event.target is None
    with factory() as sql:
        assert sql.get(LiveSession, sid).end_time == (last_seen if elapsed > 180 else None)
    assert runtime_state.PENDING_SESSION_ENDS.get(ROOM) == (None if elapsed > 180 else last_seen)
    assert totals(factory)[0] == 17 * 60



def test_missing_start_during_grace_waits_for_confirmed_reopen(duration_state, monkeypatch):
    factory, deps, _ = duration_state
    sid = start_live()
    ended = START + datetime.timedelta(minutes=10)
    room_lifecycle.defer_live_session_finish(ROOM, ended, deps)
    runtime_state.LAST_STATUS[ROOM] = 0
    runtime_state.ROOM_UIDS[ROOM] = 99
    reopened = ended + datetime.timedelta(seconds=180)
    now = reopened + datetime.timedelta(seconds=5)
    observations = iter([{"live_status": 1}, {"live_status": 1, "live_time": int(reopened.timestamp())}])

    async def batch(rooms):
        assert rooms == [ROOM]
        return {str(ROOM): {"room_id": ROOM, "uid": 99, **next(observations)}}

    async def tick(_):
        with factory() as sql:
            assert sql.get(LiveSession, sid).end_time is None
        if runtime_state.LAST_STATUS[ROOM] == 1:
            raise asyncio.CancelledError

    monkeypatch.setattr(runtime_state, "aiohttp_session", object())
    monkeypatch.setattr(monitoring_jobs, "_now", lambda: now)
    monkeypatch.setattr(monitoring_jobs.room_config, "get_room_ids", lambda: [ROOM])
    monkeypatch.setattr(monitoring_jobs.bilibili_gateway, "fetch_status_batch", batch)
    monkeypatch.setattr(monitoring_jobs.asyncio, "sleep", tick)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(monitoring_jobs.monitor_all_rooms_status())
    assert runtime_state.event_session(ROOM) == sid
    assert runtime_state.STREAM_STARTS[ROOM] == reopened


def test_legacy_mixed_segments_need_prior_violation_evidence(duration_state, monkeypatch, tmp_path):
    from conftest import _ORIG_INSPECT
    from app.backfill import backfill_live_duration as repair

    factory, _, engine = duration_state
    monkeypatch.setattr(repair, "Session", factory)
    monkeypatch.setattr(repair, "engine", engine)
    monkeypatch.setattr(repair, "inspect", _ORIG_INSPECT)
    stamp = START.date().isoformat()
    sid = start_live()
    resumed = START + datetime.timedelta(hours=2, minutes=1)
    end = resumed + datetime.timedelta(hours=1)
    with factory.begin() as session:
        row = session.get(LiveSession, sid)
        row.end_time = end
        row.duration_ledger = json.dumps({
            "days": {stamp: {"room_live_stats": 7200}},
            "segment_days": {stamp: {"room_live_stats": 3600}}, "segment_start": resumed.isoformat(),
        })
        session.add(RoomLiveStats(room_id=ROOM, date=START.date(), duration=7200))
    messages = []
    repair.backfill(apply=True, emit=messages.append)
    assert totals(factory) == (7200, 1)
    assert "待核对 1 场" in messages[-1]
    log = tmp_path / "events.log"
    log.write_text(
        f"{START} - INFO - [LiveWarning] broadcast duration invalid room_id={ROOM + 1} session_id={sid}\n"
        f"{end} - INFO - [CutOff] offline with grace room_id={ROOM} session_id={sid} end_time={end}\n",
        encoding="utf-8",
    )
    repair.backfill(apply=True, event_times=repair.read_event_times([log]), emit=messages.append)
    assert totals(factory) == (7200, 1)
    with log.open("a", encoding="utf-8") as file:
        file.write(f"{START} - INFO - [LiveWarning] broadcast duration invalid room_id={ROOM} session_id={sid}\n")
    repair.backfill(apply=True, event_times=repair.read_event_times([log]), emit=messages.append)
    assert totals(factory) == (10860, 1)
    repair.backfill(apply=True, emit=messages.append)
    assert "0 场，时长差额 +0 秒，待核对 0 场" in messages[-1]
    assert totals(factory) == (10860, 1)


def test_earlier_forced_end_corrects_only_actual_seconds(duration_state):
    factory, deps, _ = duration_state
    start_live()
    observed_end = START + datetime.timedelta(hours=2)
    room_lifecycle.defer_live_session_finish(ROOM, observed_end, deps)
    actual_end = observed_end - datetime.timedelta(seconds=8)
    for _ in range(2):
        dispatch(command("CUT_OFF", actual_end))
    room_lifecycle.finish_expired_live_sessions(observed_end + datetime.timedelta(minutes=4), deps)
    assert totals(factory) == (7192, 0)
