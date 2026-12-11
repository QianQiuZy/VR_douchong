import asyncio
import datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call

import pytest
from sqlalchemy.exc import SQLAlchemyError

from app import bilibili_gateway, monitoring_jobs as jobs, runtime_state


class FansResponse:
    def __init__(self, status, payload):
        self.status = status
        self.json = AsyncMock(return_value=payload)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        pass


def stub_fans_response(monkeypatch, status, payload):
    response = FansResponse(status, payload)
    monkeypatch.setattr(runtime_state, "aiohttp_session", SimpleNamespace(get=Mock(return_value=response)))
    return response


@pytest.mark.parametrize(
    "status,payload",
    [
        (503, {"code": 0, "data": {"num": 10}}),
        (200, {"code": -412, "data": {"num": 10}}),
        (200, []),
        (200, {"data": {"num": 10}}),
        (200, {"code": False, "data": {"num": 10}}),
        (200, {"code": 0, "data": []}),
        (200, {"code": 0}),
        (200, {"code": 0, "data": {}}),
        (200, {"code": 0, "data": {"num": -1}}),
        (200, {"code": 0, "data": {"num": True}}),
        (200, {"code": 0, "data": {"num": 1.0}}),
        (200, {"code": 0, "data": {"num": "0"}}),
    ],
)
def test_fans_gateway_rejects_failed_or_invalid_counts(monkeypatch, status, payload):
    stub_fans_response(monkeypatch, status, payload)
    assert asyncio.run(bilibili_gateway.fetch_fans_count(20, 10)) is None


def test_fans_gateway_rejects_invalid_json(monkeypatch):
    response = stub_fans_response(monkeypatch, 200, None)
    response.json.side_effect = ValueError("invalid JSON")
    assert asyncio.run(bilibili_gateway.fetch_fans_count(20, 10)) is None


@pytest.mark.parametrize("data,expected", [
    ({}, None), ({"count": None}, None), ({"count": -1}, None),
    ({"count": False}, None), ({"count": 0}, 0), ({"count": "12"}, 12),
])
def test_concurrency_fallback_distinguishes_missing_from_zero(monkeypatch, data, expected):
    stub_fans_response(monkeypatch, 200, {"code": 0, "data": data})
    assert asyncio.run(bilibili_gateway.fetch_contribution_count(20, 10)) == expected


async def drain(worker, queue):
    task = asyncio.create_task(worker())
    try:
        await asyncio.wait_for(queue.join(), timeout=1)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


@pytest.mark.parametrize("code,fans", [(-412, 37), (0, 0)])
def test_fans_count_preserves_failed_snapshot_and_accepts_zero(monkeypatch, code, fans):
    stub_fans_response(monkeypatch, 200, {"code": code, "data": {"num": 0}})
    daily_queue, session_queue = asyncio.Queue(), asyncio.Queue()
    monkeypatch.setattr(runtime_state, "DAILY_FANS_QUEUE", daily_queue)
    monkeypatch.setattr(runtime_state, "GUARD_FANS_QUEUE", session_queue)
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {10: 20})
    monkeypatch.setattr(runtime_state, "FANS_COUNT", {10: 37})
    monkeypatch.setattr(jobs.asyncio, "sleep", AsyncMock())
    monkeypatch.setattr(bilibili_gateway, "fetch_guard_counts", AsyncMock(return_value=None))
    monkeypatch.setattr(bilibili_gateway, "fetch_room_attention", AsyncMock(return_value=None))
    daily_write, start_write, end_write = Mock(), Mock(), Mock()
    monkeypatch.setattr(jobs.Attention, "upsert_daily_fans", daily_write)
    monkeypatch.setattr(jobs.LiveSession, "update_start_counts", start_write)
    monkeypatch.setattr(jobs.LiveSession, "update_end_counts", end_write)
    today = datetime.date(2026, 12, 9)
    snapshot = runtime_state.SessionEndSnapshot(10, 30)

    async def process():
        daily_queue.put_nowait((10, today))
        session_queue.put_nowait((10, 30, "start"))
        session_queue.put_nowait((10, 30, "end"))
        await drain(jobs.daily_fans_worker, daily_queue)
        await drain(jobs.guard_fans_worker, session_queue)
        await jobs.capture_end_snapshot(snapshot)

    asyncio.run(process())

    assert runtime_state.FANS_COUNT == {10: fans}
    if code == 0:
        daily_write.assert_called_once_with(10, today, 0)
        start_write.assert_called_once_with(30, fans_count=0)
        end_write.assert_called_once_with(30, fans_count=0)
        assert snapshot.fans_count == 0
    else:
        daily_write.assert_not_called()
        start_write.assert_not_called()
        end_write.assert_not_called()
        assert snapshot.fans_count is None


@pytest.mark.parametrize(
    "worker_name,queue_name,fetch_name,write_name,value,fail_on_fetch,sleeps",
    [
        ("daily_attention", "DAILY_ATTENTION_QUEUE", "refresh_room_attention", "upsert_daily", 12, False, 0),
        ("daily_guard", "DAILY_GUARD_QUEUE", "fetch_guard_counts", "upsert_daily_guards", (1, 2, 3), True, 2),
        ("daily_fans", "DAILY_FANS_QUEUE", "fetch_fans_count", "upsert_daily_fans", 0, False, 2),
    ],
)
def test_daily_workers_isolate_failed_queue_items(
    monkeypatch, caplog, worker_name, queue_name, fetch_name, write_name, value, fail_on_fetch, sleeps,
):
    queue = asyncio.Queue()
    today = datetime.date(2026, 12, 9)
    for room_id in (10, 11):
        queue.put_nowait((room_id, today))
    monkeypatch.setattr(runtime_state, queue_name, queue)
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {10: 20, 11: 21})
    monkeypatch.setattr(runtime_state, "GUARD_COUNTS", {})
    monkeypatch.setattr(runtime_state, "FANS_COUNT", {})
    monkeypatch.setattr(jobs, "_now", lambda: datetime.datetime(2026, 12, 9))
    sleep = AsyncMock()
    monkeypatch.setattr(jobs.asyncio, "sleep", sleep)
    fault = SQLAlchemyError("write failed")
    fetch = AsyncMock(side_effect=[TimeoutError("request failed") if fail_on_fetch else value, value])
    write = Mock(side_effect=None if fail_on_fetch else [fault, None])
    monkeypatch.setattr(bilibili_gateway, fetch_name, fetch)
    monkeypatch.setattr(jobs.Attention, write_name, write)

    asyncio.run(drain(getattr(jobs, f"{worker_name}_worker"), queue))

    assert queue.empty() and fetch.await_count == 2
    assert write.call_args_list == ([call(11, today, value)] if fail_on_fetch
                                    else [call(10, today, value), call(11, today, value)])
    assert sleep.await_args_list == [call(1.0)] * sleeps
    assert f"task={worker_name} room_id=10" in caplog.text
    assert ("TimeoutError" if fail_on_fetch else "SQLAlchemyError") in caplog.text


def test_guard_fans_worker_processes_both_phases_and_drains_after_failures(monkeypatch, caplog):
    queue = asyncio.Queue()
    queue.put_nowait((10, 30, "start"))
    queue.put_nowait((11, 31, "end"))
    monkeypatch.setattr(runtime_state, "GUARD_FANS_QUEUE", queue)
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {10: 20, 11: 21})
    monkeypatch.setattr(runtime_state, "GUARD_COUNTS", {})
    monkeypatch.setattr(runtime_state, "FANS_COUNT", {})
    guard = AsyncMock(side_effect=[TimeoutError(), (1, 2, 3)])
    fans = AsyncMock(side_effect=[6, 0])
    sleep = AsyncMock()
    monkeypatch.setattr(jobs.asyncio, "sleep", sleep)
    monkeypatch.setattr(bilibili_gateway, "fetch_guard_counts", guard)
    monkeypatch.setattr(bilibili_gateway, "fetch_fans_count", fans)
    start_write = Mock(side_effect=SQLAlchemyError("write failed"))
    end_write = Mock()
    monkeypatch.setattr(jobs.LiveSession, "update_start_counts", start_write)
    monkeypatch.setattr(jobs.LiveSession, "update_end_counts", end_write)

    asyncio.run(drain(jobs.guard_fans_worker, queue))

    assert queue.empty()
    assert fans.await_args_list == [call(20, 10), call(21, 11)]
    start_write.assert_called_once_with(30, fans_count=6)
    assert end_write.call_args_list == [call(31, guard_1=1, guard_2=2, guard_3=3), call(31, fans_count=0)]
    assert sleep.await_args_list == [call(1.0)] * 4
    assert "task=guard_snapshot room_id=10 处理失败 error_type=TimeoutError" in caplog.text
    assert "task=fans_snapshot room_id=10 处理失败 error_type=SQLAlchemyError" in caplog.text


@pytest.mark.parametrize(
    "scheduler,fetch_name,fetch_calls,room_delay,interval,task",
    [
        ("refresh_attention_scheduler", "fetch_room_info_and_update",
         [call(10, update_uid=False), call(11, update_uid=False)], 0.3, 10800, "attention_refresh"),
        ("concurrency_poll_scheduler", "fetch_contribution_count",
         [call(20, 10), call(21, 11)], 0.1, 15, "concurrency_poll"),
    ],
)
def test_polling_continues_after_first_room_fails(
    monkeypatch, caplog, scheduler, fetch_name, fetch_calls, room_delay, interval, task,
):
    monkeypatch.setattr(jobs.room_config, "get_room_ids", lambda: [10, 11])
    monkeypatch.setattr(runtime_state, "CURRENT_SESSIONS", {10: 30, 11: 31})
    monkeypatch.setattr(runtime_state, "LAST_STATUS", {10: 1, 11: 1})
    monkeypatch.setattr(runtime_state, "ROOM_UIDS", {10: 20, 11: 21})
    fetch = AsyncMock(side_effect=[TimeoutError(), 16])
    sample = Mock()
    sleep = AsyncMock(side_effect=[None, None, asyncio.CancelledError()])
    monkeypatch.setattr(jobs.asyncio, "sleep", sleep)
    monkeypatch.setattr(bilibili_gateway, fetch_name, fetch)
    monkeypatch.setattr(jobs, "update_concurrency_cache", sample)

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(getattr(jobs, scheduler)())

    assert fetch.await_args_list == fetch_calls
    assert sleep.await_args_list == [call(room_delay), call(room_delay), call(interval)]
    assert f"task={task} room_id=10 处理失败 error_type=TimeoutError" in caplog.text
    if task == "concurrency_poll":
        sample.assert_called_once_with(11, 31, 16)


def test_danmaku_flusher_keeps_processing_rooms_and_retries_next_round(monkeypatch, caplog):
    monkeypatch.setattr(runtime_state, "CURRENT_SESSIONS", {10: 30, 11: 31})
    monkeypatch.setattr(runtime_state, "LAST_STATUS", {10: 1, 11: 1})
    monkeypatch.setattr(runtime_state, "DANMAKU_PENDING", {10: object(), 11: object()})
    sleep = AsyncMock(side_effect=[None, None, asyncio.CancelledError()])
    observations = Mock(side_effect=[SQLAlchemyError(), None])
    checkpoint = Mock(side_effect=[SQLAlchemyError(), None, None, None])
    now = datetime.datetime(2026, 12, 9)
    retry = Mock()
    flush = Mock(side_effect=[SQLAlchemyError(), None, None, None])
    monkeypatch.setattr(jobs.asyncio, "sleep", sleep)
    monkeypatch.setattr(jobs.LiveSession, "checkpoint_live_observations", observations)
    monkeypatch.setattr(jobs, "retry_failed_buckets", retry)
    monkeypatch.setattr(jobs, "_now", lambda: now)
    monkeypatch.setattr(jobs, "checkpoint_session", checkpoint)
    monkeypatch.setattr(jobs, "flush_pending_danmaku_for_room", flush)

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(jobs.danmaku_flush_scheduler())

    assert sleep.await_args_list == [call(60)] * 3
    assert checkpoint.call_args_list == [call(30, now), call(31, now)] * 2
    assert flush.call_args_list == [call(10, 30), call(11, 31)] * 2
    assert retry.call_count == 2
    assert "task=danmaku_flush room_id=10 处理失败 error_type=SQLAlchemyError" in caplog.text
