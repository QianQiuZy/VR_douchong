from __future__ import annotations

import datetime
from types import SimpleNamespace
from typing import Protocol

import pytest

from app import (
    bootstrap,
    config,
    event_ingestion,
    metrics_runtime,
    monitoring_jobs,
    redis_metrics,
    runtime_state,
)


class _DanmakuCountView(Protocol):
    total: int
    emoticon: int
    captain: int
    admiral: int
    governor: int
    normal: int


@pytest.fixture(autouse=True)
def clear_runtime_buckets():
    with metrics_runtime._lock:
        metrics_runtime._buckets.clear()
    runtime_state.DANMAKU_PENDING.clear()
    yield
    with metrics_runtime._lock:
        metrics_runtime._buckets.clear()
    runtime_state.DANMAKU_PENDING.clear()


def test_redis_registration_keeps_room_and_site_scopes():
    client = redis_metrics._client
    event_date = datetime.datetime.now(runtime_state.SHANGHAI).date()
    month = event_date.strftime("%Y%m")

    first = redis_metrics.register_payer(301, 44, 0, 1001, event_date, month, steel_coin=True)
    second = redis_metrics.register_payer(302, 45, 0, 1001, event_date, month, steel_coin=True)

    assert first.session is not None and first.session.added is True and first.session.size == 1
    assert first.daily.added is True and first.daily.size == 1
    assert first.monthly.added is True and first.monthly.size == 1
    assert first.steel_coin is not None and first.steel_coin.added is True
    assert second.daily.added is True and second.monthly.added is True
    assert second.steel_coin is not None and second.steel_coin.added is True
    again = redis_metrics.register_payer(301, 44, 0, 1001, event_date, month, steel_coin=True)
    assert not again.steel_coin.added and again.steel_coin.size == 1
    assert client.ttl(f"vr:payer:day:{event_date:%Y%m%d}:301") == -1


def test_runtime_flushes_relative_buckets_and_keeps_launch_month(monkeypatch):
    writes: list[dict[str, int | float | str | datetime.datetime | None]] = []
    monkeypatch.setattr(
        metrics_runtime.LiveSession15mStats,
        "upsert",
        lambda **values: writes.append(values) or True,
    )
    start = datetime.datetime(2026, 8, 31, 23, 55, 0).astimezone().replace(tzinfo=None)

    metrics_runtime.start_session(44, 301, start)
    metrics_runtime.record_concurrency(44, start + datetime.timedelta(minutes=1), 10)
    metrics_runtime.record_concurrency(44, start + datetime.timedelta(minutes=5), 20)
    metrics_runtime.record_payment(
        44,
        start + datetime.timedelta(minutes=15),
        gift=10.0,
        payer_added=True,
    )
    metrics_runtime.record_concurrency(44, start + datetime.timedelta(minutes=16), 4)
    metrics_runtime.flush_session(44, start + datetime.timedelta(minutes=16))

    assert [row["bucket_index"] for row in writes] == [0, 1]
    assert all(row["month"] == "202608" for row in writes)
    assert writes[0]["end_time"] == start + datetime.timedelta(minutes=15)
    assert writes[0]["avg_concurrency"] == 15.0
    assert writes[0]["max_concurrency"] == 20
    assert writes[0]["payer_count"] == 0
    assert writes[0]["danmaku_count"] == 0
    assert writes[1]["gift"] == 10.0
    assert writes[1]["avg_concurrency"] == 4.0
    assert writes[1]["max_concurrency"] == 4
    assert writes[1]["payer_count"] == 1


def test_shutdown_flush_drains_pending_danmaku_before_metrics(monkeypatch):
    calls: list[str] = []
    runtime_state.CURRENT_SESSIONS[301] = 44
    monkeypatch.setattr(
        bootstrap.monitoring_jobs,
        "flush_pending_danmaku_for_room",
        lambda *_args: calls.append("danmaku"),
    )
    monkeypatch.setattr(bootstrap, "checkpoint_session", lambda *_args: calls.append("metrics"))

    bootstrap._flush_active_metrics(datetime.datetime(2026, 8, 30, 12, 0, 0).astimezone().replace(tzinfo=None))

    assert calls == ["danmaku", "metrics"]
    runtime_state.CURRENT_SESSIONS.pop(301, None)


def test_pending_danmaku_flush_updates_parent_and_15m_bucket(monkeypatch):
    writes: list[tuple[int, _DanmakuCountView]] = []
    parent_writes: list[tuple[int, _DanmakuCountView]] = []
    monthly_writes: list[tuple[int, str, _DanmakuCountView]] = []
    monkeypatch.setattr(
        metrics_runtime.LiveSession15mStats,
        "add_danmaku_counts",
        classmethod(
            lambda _cls, target, counts: writes.append((target.bucket_index, counts)) or True
        ),
    )
    monkeypatch.setattr(
        monitoring_jobs,
        "LiveSession",
        SimpleNamespace(
            add_danmaku_by_id=lambda session_id, counts: (
                parent_writes.append((session_id, counts)) or True
            )
        ),
    )
    monkeypatch.setattr(
        monitoring_jobs,
        "RoomStatsMonthly",
        SimpleNamespace(
            add_danmaku_counts=lambda room_id, month, counts: monthly_writes.append(
                (room_id, month, counts)
            )
            or True
        ),
    )
    start = datetime.datetime(2026, 8, 30, 12, 0, 0).astimezone().replace(tzinfo=None)
    handler = event_ingestion.MyHandler()
    runtime_state.LAST_STATUS[301] = 1
    metrics_runtime.start_session(44, 301, start)
    runtime_state.CURRENT_SESSIONS[301] = 44

    for privilege_type, dm_type in ((3, 1), (3, 0), (2, 0), (1, 0), (0, 1), (0, 0), (0, 2)):
        handler.__getattribute__("_on_danmaku")(
            SimpleNamespace(room_id=301),
            SimpleNamespace(
                is_mirror=False,
                privilege_type=privilege_type,
                dm_type=dm_type,
                msg="[大笑][大笑]" if dm_type == 0 else "鼠爱大米",
                mode_info={"extra": {"emots": {"[大笑]": {}}}} if dm_type == 0 else {},
                timestamp=int(start.timestamp()),
            ),
        )

    monitoring_jobs.flush_pending_danmaku_for_room(301, 44, start + datetime.timedelta(minutes=1))
    metrics_runtime.flush_session(44, start + datetime.timedelta(minutes=1))

    assert len(parent_writes) == 1
    parent_counts = parent_writes[0][1]
    assert parent_writes[0][0] == 44
    assert parent_counts.total == 7
    assert parent_counts.emoticon == 2
    assert parent_counts.captain == 2
    assert parent_counts.admiral == 1
    assert parent_counts.governor == 1
    assert parent_counts.normal == 3
    assert len(monthly_writes) == 1
    assert monthly_writes[0][0:2] == (301, "202608")
    assert monthly_writes[0][2] == parent_counts
    assert writes[0][0] == 0
    assert writes[0][1] == parent_counts
    assert 301 not in runtime_state.DANMAKU_PENDING
    runtime_state.LAST_STATUS.pop(301, None)


@pytest.mark.parametrize("running_writer", [False, True])
def test_danmaku_waits_for_lifecycle_to_restore_the_session(monkeypatch, running_writer):
    from unittest.mock import Mock
    from app.models import LiveSession

    room = 39811
    lookup = Mock(side_effect=AssertionError("synchronous session lookup from WebSocket callback"))
    monkeypatch.setattr(LiveSession, "find_open_session", lookup)
    monkeypatch.setattr(event_ingestion.payment_writer, "writer", object() if running_writer else None)
    monkeypatch.setitem(runtime_state.LAST_STATUS, room, 1)
    monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {})
    event_ingestion.MyHandler()._on_danmaku(
        SimpleNamespace(room_id=room), SimpleNamespace(timestamp=1_798_732_799, uid=5)
    )
    batch = runtime_state.DANMAKU_PENDING[room]
    assert sum(counts.total for counts in batch.monthly.values()) == 1
    assert not batch.sessions and not batch.buckets
    lookup.assert_not_called()


def test_danmaku_monthly_counts_follow_event_calendar_month(monkeypatch):
    monthly_writes: list[tuple[int, str, _DanmakuCountView]] = []
    parent_writes: list[_DanmakuCountView] = []
    monkeypatch.setattr(
        monitoring_jobs,
        "RoomStatsMonthly",
        SimpleNamespace(
            add_danmaku_counts=lambda room_id, month, counts: monthly_writes.append(
                (room_id, month, counts)
            )
            or True
        ),
    )
    monkeypatch.setattr(
        monitoring_jobs,
        "LiveSession",
        SimpleNamespace(
            add_danmaku_by_id=lambda _session_id, counts: parent_writes.append(counts) or True
        ),
    )
    handler = event_ingestion.MyHandler()
    runtime_state.LAST_STATUS[301] = 1
    first_event_time = datetime.datetime.fromtimestamp(1_798_732_799).astimezone().replace(tzinfo=None)
    metrics_runtime.start_session(44, 301, first_event_time)
    runtime_state.CURRENT_SESSIONS[301] = 44

    handler.__getattribute__("_on_danmaku")(
        SimpleNamespace(room_id=301),
        SimpleNamespace(is_mirror=False, privilege_type=3, timestamp=1_798_732_799),
    )
    handler.__getattribute__("_on_danmaku")(
        SimpleNamespace(room_id=301),
        SimpleNamespace(is_mirror=False, privilege_type=0, timestamp=1_798_732_801),
    )
    runtime_state.LAST_STATUS[302] = 0
    handler.__getattribute__("_on_danmaku")(
        SimpleNamespace(room_id=302),
        SimpleNamespace(is_mirror=False, privilege_type=1, timestamp=1_798_732_801),
    )

    monitoring_jobs.flush_pending_danmaku_for_room(301, 44)

    assert [(room_id, month) for room_id, month, _counts in monthly_writes] == [
        (301, "202612"),
        (301, "202701"),
    ]
    assert monthly_writes[0][2].captain == 1
    assert monthly_writes[1][2].normal == 1
    assert parent_writes[0].total == 2
    assert 302 not in runtime_state.DANMAKU_PENDING
    runtime_state.LAST_STATUS.pop(301, None)
    runtime_state.LAST_STATUS.pop(302, None)


def test_failed_partial_checkpoint_cannot_overwrite_later_interval_totals(monkeypatch):
    attempts = []
    monkeypatch.setattr(metrics_runtime, "_failed_writes", {})

    def save(**values):
        attempts.append((values["bucket_index"], values["gift"]))
        return len(attempts) >= 3

    monkeypatch.setattr(metrics_runtime.LiveSession15mStats, "upsert", save)
    start = datetime.datetime(2026, 11, 1)
    metrics_runtime.start_session(42, 123, start)
    metrics_runtime.record_payment(42, start, gift=7)
    metrics_runtime.checkpoint_session(42, start + datetime.timedelta(minutes=5))
    metrics_runtime.record_payment(42, start + datetime.timedelta(minutes=6), gift=2)
    metrics_runtime.record_payment(42, start + datetime.timedelta(minutes=15), gift=3)
    metrics_runtime.retry_failed_buckets()
    metrics_runtime.checkpoint_session(42, start + datetime.timedelta(minutes=16))
    metrics_runtime.retry_failed_buckets()
    assert attempts == [(0, 7), (0, 9), (0, 9), (1, 3)]


def test_sigterm_drains_active_collector_in_child_process():
    import os
    import subprocess
    import sys
    import textwrap

    if os.name != "posix":
        pytest.skip("Unix signal handling")
    script = textwrap.dedent("""
        import asyncio
        import os
        import signal
        from app import bootstrap

        async def collector():
            loop = asyncio.get_running_loop()
            loop.call_soon(os.kill, os.getpid(), signal.SIGTERM)
            try:
                await asyncio.Event().wait()
            finally:
                loop.call_soon(os.kill, os.getpid(), signal.SIGTERM)
                await asyncio.sleep(0.01)
                print("drained")

        bootstrap.main = collector
        asyncio.run(bootstrap._run_collector())
    """)
    result = subprocess.run([sys.executable, "-c", script], cwd=config.PROJECT_ROOT, text=True, capture_output=True,
                            timeout=30, check=True)
    assert "drained" in result.stdout.splitlines()


def test_opening_payment_journal_preserves_fifo_and_legacy_danmaku(tmp_path, monkeypatch):
    import sqlite3
    from collections import Counter
    from contextlib import closing
    from unittest.mock import Mock

    from redis.exceptions import ConnectionError
    from app import opening_payment_journal as journal
    from app.ws_event_buffer import BucketPayments

    rooms = tmp_path / "config" / "rooms.json"
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(rooms))
    for attr in ("_buckets", "_failed_writes", "_opening_payments"):
        monkeypatch.setattr(metrics_runtime, attr, {})
    monkeypatch.setattr(metrics_runtime, "opening_payer_sizes", Mock(side_effect=ConnectionError()))
    start = datetime.datetime(2026, 12, 1, 12)
    metrics_runtime.start_session(44, 301, start)
    target = metrics_runtime.danmaku_bucket_target(44, start)
    first = {target: BucketPayments(start, Counter(gift=3, blind_box_profit=-4), {7, 8})}
    second = {target: BucketPayments(start, Counter(guard=2), {8})}
    metrics_runtime.queue_opening_payments(44, first)  # Journal directory temporarily unavailable.
    assert metrics_runtime.pending_payment_rooms() == {301}
    rooms.parent.mkdir()
    with closing(sqlite3.connect(journal.journal_path())) as db, db:
        db.execute("CREATE TABLE batch (seq INTEGER PRIMARY KEY, room INTEGER, token TEXT, data TEXT)")
        db.execute("INSERT INTO batch VALUES(1,301,'old','existing danmaku')")
    assert journal.load() == {}
    metrics_runtime.queue_opening_payments(44, second)
    backlog = journal.load()[301]
    assert [batch.groups for batch in backlog] == [first, second]
    assert len({batch.token for batch in backlog}) == 2

    monkeypatch.setattr(metrics_runtime, "_opening_payments", {})
    metrics_runtime.load_opening_payments()
    committed = Mock()
    monkeypatch.setattr(metrics_runtime, "opening_payer_sizes", lambda *args: (2, {0: 2}))
    monkeypatch.setattr(metrics_runtime, "save_opening_payments", committed)
    metrics_runtime.retry_failed_buckets()
    assert [call.args[2] for call in committed.call_args_list] == [batch.token for batch in backlog]
    assert not journal.load()
    with closing(sqlite3.connect(journal.journal_path())) as db:
        assert db.execute("SELECT data FROM batch").fetchall() == [("existing danmaku",)]
