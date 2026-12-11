"""Live monitoring workers, schedulers, client control, and caches.

# noqa: SIZE_OK — these coupled background jobs share queue identity and timing contracts.
"""

import asyncio
import datetime
import logging
import random
import sqlite3
from contextlib import contextmanager
from dataclasses import replace

import redis
from sqlalchemy.exc import SQLAlchemyError

from . import metrics_runtime, ws_metric_sampling
from .concurrency_integral import VALID_MS, milliseconds
from . import (
    DanmakuCounts,
    PendingDanmaku,
    danmaku_metrics,
    danmaku_recovery,
    rounded_concurrency,
    bilibili_gateway,
    event_ingestion,
    room_config,
    room_lock_events,
    room_uid_cache,
    runtime_state,
)
from .blivedm.clients.ws_base import InitError
from .config import ATTENTION_DAILY_ROOM_SLEEP_SECONDS
from .live_client import AuthenticatedLiveClient
from .live_startup import StartupRooms, reported_start
from .live_status_polling import LiveStatusPoller, valid_room_status
from .metrics_runtime import checkpoint_session, record_concurrency, restore_session, retry_failed_buckets, start_session
from .models import (
    Attention,
    LiveSession,
    LiveSession15mStats,
    RoomStatsMonthly,
)

logger = logging.getLogger(__name__)
STARTUP_AUTH_WAIT_SECONDS = 60
CONCURRENCY_ROOM_INTERVAL_SECONDS = 0.1


def _now() -> datetime.datetime:
    return event_ingestion.now_local()


def _next_daily_target(now: datetime.datetime, hour: int, minute: int) -> datetime.datetime:
    target = now.replace(hour=hour, minute=minute, second=0, microsecond=0)
    return target + datetime.timedelta(days=1) if now >= target else target


async def _sleep_until(target: datetime.datetime) -> None:
    while True:
        remaining = (target - _now()).total_seconds()
        if remaining <= 0:
            return
        await asyncio.sleep(remaining)


async def start_client(
    room_id: int, *, daily_reconnect_from: AuthenticatedLiveClient | None = None,
) -> None:
    """Start and register one BLive client using the canonical handler."""
    from .logging_setup import api_log_context

    client = AuthenticatedLiveClient(room_id, session=runtime_state.aiohttp_session)
    if daily_reconnect_from is not None:
        client.inherit_daily_reconnect(daily_reconnect_from)
    client.set_handler(event_ingestion.MyHandler())
    # A room added by HTTP must not tag its long-lived gift/WS tasks as API work.
    with api_log_context(None):
        client.start()
    runtime_state.ROOM_CLIENTS[room_id] = client
    runtime_state.LAST_RECONNECT.setdefault(room_id, _now() - datetime.timedelta(days=random.random() * 3.0))
    logger.info("[connect] 已启动房间连接 room_id=%s", room_id)


async def reconnect_one(room_id: int) -> None:
    if runtime_state.LAST_STATUS.get(room_id, 0) == 1:
        logger.info("[reconnect] 房间 %s 已在播，跳过重连", room_id)
        return
    client = runtime_state.ROOM_CLIENTS.get(room_id)
    if client is None:
        return
    with client.daily_reconnect(STARTUP_AUTH_WAIT_SECONDS):
        try:
            await client.stop_and_close()
        except asyncio.CancelledError:
            if asyncio.current_task().cancelling():
                raise
            logger.debug("[reconnect] room=%s stop_and_close 触发取消（预期），忽略", room_id)
        except Exception as exc:
            logger.exception("[reconnect] stop_and_close 异常 room=%s: %s", room_id, type(exc).__name__, exc_info=False)
        await asyncio.sleep(3)
        if runtime_state.ROOM_CLIENTS.get(room_id) is not client:
            return
        await start_client(room_id, daily_reconnect_from=client)
    runtime_state.LAST_RECONNECT[room_id] = _now()
    logger.info("[reconnect] 房间 %s 已启动计划重连", room_id)


async def _wait_for_first_connection(room_id: int, start_lock: asyncio.Lock) -> None:
    try:
        while room_id in room_config.get_room_ids():
            client = runtime_state.ROOM_CLIENTS.get(room_id)
            if client is None:
                return
            try:
                await client.wait_connected()
            except InitError:
                logger.warning("[connect] 房间初始化失败，重试 room_id=%s", room_id)
                await asyncio.sleep(3)
                async with start_lock:
                    if room_id in room_config.get_room_ids() and runtime_state.ROOM_CLIENTS.get(room_id) is client:
                        await start_client(room_id)
                        await asyncio.sleep(3)
            else:
                if runtime_state.ROOM_CLIENTS.get(room_id) is client:
                    logger.info("[connect] 房间鉴权成功 room_id=%s", room_id)
                    return
    finally:
        runtime_state.ROOMS_AWAITING_FIRST_AUTH.discard(room_id)


async def run_clients_loop() -> None:
    startup = StartupRooms()
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(monitor_all_rooms_status(startup))
        await startup.connect(start_client, _wait_for_first_connection, STARTUP_AUTH_WAIT_SECONDS)


def init_concurrency_cache(
    room_id: int,
    session_id: int,
    start_time: datetime.datetime | None = None,
    integrated: bool = False,
) -> None:
    if not integrated:
        runtime_state.CONCURRENCY_CACHE[room_id] = {"session_id": int(session_id), "total": 0,
                                                    "samples": 0, "max": 0, "last": 0}
    start_session(session_id, room_id, start_time or _now(), integrated=integrated)


def update_concurrency_cache(room_id: int, session_id: int, count: int) -> None:
    cache = runtime_state.CONCURRENCY_CACHE.get(room_id)
    if not cache or cache.get("session_id") != session_id:
        init_concurrency_cache(room_id, session_id)
        cache = runtime_state.CONCURRENCY_CACHE[room_id]
    cache["total"] = int(cache.get("total", 0)) + int(count)
    cache["samples"] = int(cache.get("samples", 0)) + 1
    cache["max"] = max(int(cache.get("max", 0)), int(count))
    cache["last"] = int(count)
    record_concurrency(session_id, _now(), int(count))


def finalize_concurrency_cache(room_id: int, session_id: int | None) -> tuple[float | None, int | None]:
    result = metrics_runtime.concurrency_snapshot(room_id, session_id)
    return (rounded_concurrency(result[0]), result[1]) if result else (None, None)


def flush_pending_danmaku_for_room(
    room_id: int,
    session_id: int | None = None,
    event_time: datetime.datetime | None = None,
) -> None:
    if danmaku_recovery.schedule_capture(room_id):
        return
    pending = runtime_state.DANMAKU_PENDING.get(room_id)
    if pending is None:
        return
    if room_id in runtime_state.DANMAKU_RECOVERY_ROOMS:
        try:
            danmaku_recovery.capture([room_id])
        except (OSError, sqlite3.Error):
            logger.exception("[DanmakuRecovery] 房间 %s 暂存失败，保留内存批次", room_id)
        return
    persist_danmaku_batch(room_id, pending)
    if pending.is_empty():
        runtime_state.DANMAKU_PENDING.pop(room_id, None)


def persist_danmaku_batch(room_id: int, pending: PendingDanmaku) -> None:
    total = sum(counts.total for counts in pending.sessions.values())

    def persist(items, key, scope, writer):
        try:
            counts = danmaku_metrics.prepare(pending, key, scope, items[key])
        except redis.RedisError as exc:
            logger.warning("[Danmaku] 保留待重试批次 scope=%s error=%s", scope.key, type(exc).__name__)
            original = items[key]
            if original.total and writer(key, replace(original, audience=danmaku_metrics.Audience(None, None))):
                # The legacy totals are durable. Retry only the sender snapshot.
                items[key] = DanmakuCounts()
            return
        if writer(key, counts):
            del items[key]
            pending.results.pop(key, None)

    for month in tuple(sorted(pending.monthly)):
        scope = danmaku_metrics.Scope(f"month:{month}:{room_id}", danmaku_metrics.month_start(month))
        persist(pending.monthly, month, scope, lambda key, counts: RoomStatsMonthly.add_danmaku_counts(room_id, key, counts))
    for pending_id in tuple(sorted(pending.sessions)):
        # The original bucket retains the parent start even after the session closes.
        start = pending.session_starts.get(pending_id, datetime.datetime.min)
        persist(pending.sessions, pending_id, danmaku_metrics.Scope(f"session:{pending_id}", start),
                LiveSession.add_danmaku_by_id)
        if pending_id not in pending.sessions:
            pending.session_starts.pop(pending_id, None)
    for target in tuple(pending.buckets):
        scope = danmaku_metrics.Scope(f"bucket:{target.session_id}:{target.bucket_index}", target.start_time, ranked=False)
        persist(pending.buckets, target, scope, LiveSession15mStats.add_danmaku_counts)
    logger.debug("[Danmaku] room_id=%s 下播/停用即时落库 +%s", room_id, total)


async def capture_end_snapshot(snapshot: runtime_state.SessionEndSnapshot) -> None:
    """Start all end reads immediately, independently of the periodic queues."""
    uid = runtime_state.ROOM_UIDS.get(snapshot.room_id)

    async def capture(field, fetch, *args):
        try:
            value = await fetch(*args)
            setattr(snapshot, field, value)
            if value is None:
                logger.warning("[EndSnapshot] room_id=%s field=%s 采集失败，保留缺失值", snapshot.room_id, field)
        except Exception as exc:
            logger.error("[EndSnapshot] room_id=%s field=%s 采集失败 error_type=%s", snapshot.room_id, field, type(exc).__name__)

    reads = [capture("attention", bilibili_gateway.fetch_room_attention, snapshot.room_id)]
    if uid is not None:
        reads.extend((
            capture("guard_counts", bilibili_gateway.fetch_guard_counts, uid, snapshot.room_id),
            capture("fans_count", bilibili_gateway.fetch_fans_count, uid, snapshot.room_id),
        ))
    else:
        logger.warning("[EndSnapshot] room_id=%s 未找到 uid，守护与粉丝团快照缺失", snapshot.room_id)
    await asyncio.gather(*reads)


@contextmanager
def _isolate_job(task: str, room_id: int | None = None):
    try:
        yield
    except Exception as exc:
        logger.error("[Worker] task=%s room_id=%s 处理失败 error_type=%s", task, room_id, type(exc).__name__)


async def attention_worker() -> None:
    while True:
        room_id, session_id, phase, target_date = await runtime_state.ATTENTION_QUEUE.get()
        try:
            if phase == "start" and session_id and runtime_state.CURRENT_SESSIONS.get(room_id) != session_id:
                continue
            attention = await bilibili_gateway.refresh_room_attention(room_id)
            if attention is None:
                continue
            if phase == "start" and session_id:
                LiveSession.update_start_attention(session_id, attention)
            elif phase == "end" and session_id:
                LiveSession.update_end_attention(session_id, attention)
            else:
                Attention.upsert_daily(room_id, target_date, attention)
        except Exception as exc:
            logger.error("[Worker] task=attention room_id=%s phase=%s 处理失败 error_type=%s", room_id, phase, type(exc).__name__)
        finally:
            runtime_state.ATTENTION_QUEUE.task_done()


async def daily_attention_worker() -> None:
    while True:
        room_id, target_date = await runtime_state.DAILY_ATTENTION_QUEUE.get()
        try:
            if target_date != _now().date():
                continue
            with _isolate_job("daily_attention", room_id):
                attention = await bilibili_gateway.refresh_room_attention(room_id)
                if attention is not None:
                    Attention.upsert_daily(room_id, target_date, attention)
        finally:
            runtime_state.DAILY_ATTENTION_QUEUE.task_done()


async def fetch_fans_sample(uid, room_id, *, boundary=False):
    sample = None if boundary else ws_metric_sampling.calibrated(room_id, "fans")
    if sample is None:
        sample = await bilibili_gateway.fetch_fans_count(uid, room_id)
        ws_metric_sampling.compare(room_id, "fans", sample)
    return sample


async def guard_fans_worker() -> None:
    while True:
        room_id, session_id, phase = await runtime_state.GUARD_FANS_QUEUE.get()
        try:
            uid = runtime_state.ROOM_UIDS.get(room_id)
            if uid is None:
                logger.warning("[Guard/Fans] room_id=%s 未找到 uid，跳过", room_id)
                continue
            with _isolate_job("guard_snapshot", room_id):
                guard_values = await bilibili_gateway.fetch_guard_counts(uid, room_id)
                if guard_values is not None:
                    guard_1, guard_2, guard_3 = guard_values
                    runtime_state.GUARD_COUNTS[room_id] = {"guard_1": guard_1, "guard_2": guard_2, "guard_3": guard_3}
                    if session_id and phase == "start":
                        LiveSession.update_start_counts(session_id, guard_1=guard_1, guard_2=guard_2, guard_3=guard_3)
                    elif session_id and phase == "end":
                        LiveSession.update_end_counts(session_id, guard_1=guard_1, guard_2=guard_2, guard_3=guard_3)
            await asyncio.sleep(1.0)
            with _isolate_job("fans_snapshot", room_id):
                fans = await fetch_fans_sample(uid, room_id, boundary=phase in ("start", "end"))
                if fans is not None:
                    runtime_state.FANS_COUNT[room_id] = fans
                    if session_id and phase == "start":
                        LiveSession.update_start_counts(session_id, fans_count=fans)
                    elif session_id and phase == "end":
                        LiveSession.update_end_counts(session_id, fans_count=fans)
            await asyncio.sleep(1.0)
        finally:
            runtime_state.GUARD_FANS_QUEUE.task_done()


async def daily_guard_worker() -> None:
    while True:
        room_id, target_date = await runtime_state.DAILY_GUARD_QUEUE.get()
        try:
            uid = runtime_state.ROOM_UIDS.get(room_id)
            if uid is None:
                logger.warning("[Guard] room_id=%s 未找到 uid，跳过每日快照", room_id)
                continue
            with _isolate_job("daily_guard", room_id):
                values = await bilibili_gateway.fetch_guard_counts(uid, room_id)
                if values is not None:
                    runtime_state.GUARD_COUNTS[room_id] = dict(zip(("guard_1", "guard_2", "guard_3"), values))
                    Attention.upsert_daily_guards(room_id, target_date, values)
            await asyncio.sleep(1.0)
        finally:
            runtime_state.DAILY_GUARD_QUEUE.task_done()


async def daily_fans_worker() -> None:
    while True:
        room_id, target_date = await runtime_state.DAILY_FANS_QUEUE.get()
        try:
            uid = runtime_state.ROOM_UIDS.get(room_id)
            if uid is None:
                logger.warning("[Fans] room_id=%s 未找到 uid，跳过每日快照", room_id)
                continue
            with _isolate_job("daily_fans", room_id):
                fans = await fetch_fans_sample(uid, room_id)
                if fans is not None:
                    runtime_state.FANS_COUNT[room_id] = fans
                    Attention.upsert_daily_fans(room_id, target_date, fans)
            await asyncio.sleep(1.0)
        finally:
            runtime_state.DAILY_FANS_QUEUE.task_done()


async def danmaku_flush_scheduler() -> None:
    while True:
        await asyncio.sleep(60)
        with _isolate_job("live_observation_checkpoint"):
            LiveSession.checkpoint_live_observations()
        with _isolate_job("bucket_retry"):
            retry_failed_buckets()
        now = _now()
        for room_id, session_id in tuple(runtime_state.CURRENT_SESSIONS.items()):
            if runtime_state.LAST_STATUS.get(room_id) == 1 and runtime_state.event_session(room_id) == session_id:
                with _isolate_job("session_checkpoint", room_id):
                    checkpoint_session(session_id, now)
        for room_id in tuple(runtime_state.DANMAKU_PENDING):
            with _isolate_job("danmaku_flush", room_id):
                flush_pending_danmaku_for_room(room_id, runtime_state.CURRENT_SESSIONS.get(room_id))


async def refresh_attention_scheduler() -> None:
    while True:
        logger.info("[RoomInfo] 开始粉丝数刷新任务")
        for room_id in room_config.get_room_ids():
            with _isolate_job("attention_refresh", room_id):
                await bilibili_gateway.fetch_room_info_and_update(room_id, update_uid=False)
            await asyncio.sleep(0.3)
        logger.info("[RoomInfo] 本轮粉丝数刷新任务完成")
        await asyncio.sleep(3 * 3600)


async def _daily_queue_scheduler(hour: int, minute: int, queue: asyncio.Queue[tuple[int, datetime.date]]) -> None:
    while True:
        target = _next_daily_target(_now(), hour, minute)
        await _sleep_until(target)
        for room_id in room_config.get_room_ids():
            await queue.put((room_id, target.date()))
            await asyncio.sleep(ATTENTION_DAILY_ROOM_SLEEP_SECONDS)


async def attention_daily_scheduler() -> None:
    await _daily_queue_scheduler(6, 30, runtime_state.DAILY_ATTENTION_QUEUE)


async def guard_daily_scheduler() -> None:
    await _daily_queue_scheduler(6, 40, runtime_state.DAILY_GUARD_QUEUE)


async def fans_daily_scheduler() -> None:
    await _daily_queue_scheduler(6, 50, runtime_state.DAILY_FANS_QUEUE)


async def guard_fans_refresh_scheduler() -> None:
    while not runtime_state.ROOM_UIDS:
        logger.info("[Guard/Fans] 等待 UID 初始化...")
        await asyncio.sleep(1)
    while True:
        for room_id in room_config.get_room_ids():
            if runtime_state.LAST_STATUS.get(room_id, 0) != 1:
                await runtime_state.GUARD_FANS_QUEUE.put((room_id, None, None))
                await asyncio.sleep(0.1)
        await asyncio.sleep(3600)


async def _fallback_count(room_id, uid, session_id, state, generation, started: asyncio.Event) -> None:
    def still_current() -> bool:
        return (
            state.generation == generation
            and runtime_state.LAST_STATUS.get(room_id) == 1
            and runtime_state.event_session(room_id) == session_id
            and metrics_runtime.session_integral(session_id) is state
        )

    started.set()
    with _isolate_job("concurrency_fallback", room_id):
        if not still_current():
            return
        state.due_ms = milliseconds(_now()) + VALID_MS
        count = await bilibili_gateway.fetch_contribution_count(uid, room_id)
        if count is not None and still_current():
            metrics_runtime.observe_concurrency(session_id, _now(), count, websocket=False)


async def concurrency_fallback_scheduler() -> None:
    """Check each WS deadline independently, with at most one request per room in flight."""
    pending = {}
    async with asyncio.TaskGroup() as tasks:
        while True:
            dispatched = False
            for room_id, session_id in tuple(runtime_state.CURRENT_SESSIONS.items()):
                if runtime_state.LAST_STATUS.get(room_id) != 1 or runtime_state.event_session(room_id) != session_id:
                    continue
                state = metrics_runtime.session_integral(session_id)
                uid = runtime_state.ROOM_UIDS.get(room_id)
                if state is None or uid is None or room_id in pending or milliseconds(_now()) < state.due_ms:
                    continue
                started = asyncio.Event()
                task = tasks.create_task(_fallback_count(room_id, uid, session_id, state, state.generation, started))
                pending[room_id] = task
                task.add_done_callback(lambda _, rid=room_id: pending.pop(rid, None))
                # Space actual starts even when the event loop was delayed after create_task.
                await started.wait()
                dispatched = True
                await asyncio.sleep(CONCURRENCY_ROOM_INTERVAL_SECONDS)
            if not dispatched:
                await asyncio.sleep(0.5)


async def concurrency_poll_scheduler() -> None:
    while not runtime_state.ROOM_UIDS:
        logger.info("[Concurrency] 等待 UID 初始化...")
        await asyncio.sleep(1)
    while True:
        for room_id in room_config.get_room_ids():
            if runtime_state.LAST_STATUS.get(room_id, 0) != 1:
                continue
            uid = runtime_state.ROOM_UIDS.get(room_id)
            session_id = runtime_state.event_session(room_id)
            if uid is None or session_id is None:
                continue
            if metrics_runtime.session_integral(session_id) is not None:
                continue
            with _isolate_job("concurrency_poll", room_id):
                count = ws_metric_sampling.calibrated(room_id, "concurrency")
                if count is None:
                    count = await bilibili_gateway.fetch_contribution_count(uid, room_id)
                    ws_metric_sampling.compare(room_id, "concurrency", count)
                if (count is not None and runtime_state.event_session(room_id) == session_id
                        and runtime_state.LAST_STATUS.get(room_id, 0) == 1):
                    update_concurrency_cache(room_id, session_id, count)
            await asyncio.sleep(CONCURRENCY_ROOM_INTERVAL_SECONDS)
        await asyncio.sleep(15)


def load_cached_room_uids() -> None:
    cached_uids = room_uid_cache.load()
    cached_rooms = [room_id for room_id in room_config.get_room_ids() if room_id in cached_uids]
    for room_id in cached_rooms:
        runtime_state.ROOM_UIDS.setdefault(room_id, cached_uids[room_id])
    logger.info("[RoomUID] 已从本地缓存读取 %s 个房间的 UID", len(cached_rooms))


async def init_uids_and_attention_once(max_rounds: int = 5) -> None:
    for _ in range(max_rounds):
        missing = [room_id for room_id in room_config.get_room_ids() if room_id not in runtime_state.ROOM_UIDS]
        if not missing:
            return
        for room_id in missing:
            await bilibili_gateway.fetch_room_info_and_update(room_id, update_uid=True)
            await asyncio.sleep(0.3)


async def init_uid_and_attention_for_room(room_id: int, max_rounds: int = 3) -> None:
    if room_id in runtime_state.ROOM_UIDS:
        return
    cached_uid = room_uid_cache.load().get(room_id)
    if cached_uid is not None:
        runtime_state.ROOM_UIDS[room_id] = cached_uid
        await bilibili_gateway.fetch_room_info_and_update(room_id, update_uid=False)
        return
    for _ in range(max_rounds):
        if room_id in runtime_state.ROOM_UIDS:
            return
        await bilibili_gateway.fetch_room_info_and_update(room_id, update_uid=True)
        await asyncio.sleep(0.3)


async def bili_ticket_scheduler() -> None:
    while runtime_state.aiohttp_session is None:
        await asyncio.sleep(1)
    try:
        await bilibili_gateway.ensure_bili_ticket(force=True)
    except Exception as exc:
        logger.exception("[bili_ticket] 首次获取失败: %s", type(exc).__name__, exc_info=False)
    while True:
        target = _next_daily_target(_now(), 5, 0)
        await asyncio.sleep(max(60.0, (target - _now()).total_seconds()))
        try:
            await bilibili_gateway.ensure_bili_ticket(force=True)
        except Exception as exc:
            logger.exception("[bili_ticket] 定时刷新失败: %s", type(exc).__name__, exc_info=False)


async def reconnect_scheduler() -> None:
    while True:
        target = _next_daily_target(_now(), 6, 0)
        await asyncio.sleep(max(1.0, (target - _now()).total_seconds()))
        for room_id in room_config.get_room_ids():
            if room_id in runtime_state.ROOM_CLIENTS and runtime_state.LAST_STATUS.get(room_id, 0) != 1:
                try:
                    await reconnect_one(room_id)
                except Exception as exc:
                    logger.exception("[reconnect] 房间 %s 重连失败: %s", room_id, type(exc).__name__, exc_info=False)
                await asyncio.sleep(3 + random.uniform(0.5, 2.0))


def _recover_open_session(room_id: int, open_session: tuple[int, datetime.datetime],
                          start: datetime.datetime, now: datetime.datetime, *, changed: bool = False) -> int | None:
    """Reconcile an open SQL row before releasing the room to WebSocket ingestion."""
    from . import room_lifecycle

    session_id, original_start = open_session
    ended = runtime_state.PENDING_SESSION_ENDS.get(room_id)
    hinted_end = runtime_state.ws_end_hint(room_id)
    if ended is None:
        segment = runtime_state.STREAM_STARTS.setdefault(room_id, original_start)
        observed = max(segment, runtime_state.LAST_LIVE_OBSERVATIONS.get(session_id, segment))
        ws_restart = (hinted_end is not None and segment < start and segment <= hinted_end
                      and hinted_end.replace(microsecond=0) <= start)
        if not changed and not ws_restart and start <= observed:
            # Legacy open rows can already contain payments/samples for this
            # reported segment. Keep their parent and original bucket origin.
            runtime_state.RECOVERED_LIVE_AT[room_id] = observed
            runtime_state.GUARD_FANS_QUEUE.put_nowait((room_id, None, None))
            return session_id
        if ws_restart:
            # The start has second precision; PREPARING can carry milliseconds.
            observed = min(hinted_end, start)
        elif changed and observed >= start:
            baseline = runtime_state.RECOVERED_LIVE_AT.get(room_id, segment)
            samples = (segment, baseline, *runtime_state.RECENT_LIVE_AT.get(room_id, ()))
            observed = max(sample for sample in samples if segment <= sample < start)
        # A different broadcast started after our last evidence of the old one.
        ended = observed
    # The reported restart can be inside the grace period even if this process
    # returned later. A stale start before the interruption cannot prove that.
    same_second_restart = ended == start and (changed or hinted_end is not None)
    resumed_at = start if ended < start <= now or same_second_restart else now
    if (resumed_at - ended).total_seconds() > room_lifecycle.LIVE_SESSION_GRACE_SECONDS:
        room_lifecycle.finish_live_session(room_id, ended, lifecycle_dependencies())
        return None
    if room_id not in runtime_state.PENDING_SESSION_ENDS:
        _record_stream_segment(room_id, ended)
        runtime_state.PENDING_SESSION_ENDS[room_id] = ended
    return room_lifecycle.resume_interrupted_session(room_id, start, resumed_at)


def _restore_offline_room(room_id: int, now: datetime.datetime) -> None:
    from . import room_lifecycle

    runtime_state.SESSION_ATTRIBUTION_PAUSED.add(room_id)
    open_session = LiveSession.find_open_session(room_id, strict=True)
    if open_session is not None:
        sid, original = open_session
        restore_session(sid, room_id, original, now=now)
        runtime_state.CURRENT_SESSIONS[room_id] = sid
        ended = runtime_state.PENDING_SESSION_ENDS.get(room_id)
        if ended is None:
            segment = runtime_state.STREAM_STARTS.setdefault(room_id, original)
            ended = max(segment, runtime_state.LAST_LIVE_OBSERVATIONS.get(sid, segment))
            _record_stream_segment(room_id, ended)
            runtime_state.PENDING_SESSION_ENDS[room_id] = ended
        if (now - ended).total_seconds() > room_lifecycle.LIVE_SESSION_GRACE_SECONDS:
            room_lifecycle.finish_live_session(room_id, ended, lifecycle_dependencies())


def _apply_room_status(room_id: int, info: dict, now: datetime.datetime) -> bool:
    """Apply a confirmed room detail observation to the live session and current report."""
    from . import room_lifecycle

    locked_until = runtime_state.LOCKED_ROOM_UNTIL.get(room_id)
    if locked_until is not None:
        if now.replace(tzinfo=runtime_state.SHANGHAI).timestamp() < locked_until:
            return True
        runtime_state.LOCKED_ROOM_UNTIL.pop(room_id, None)
    status = int(info["live_status"])
    if status == 2:
        status = 0
    previous = runtime_state.LAST_STATUS.get(room_id, 0)
    start = reported_start(info, now) if status == 1 else None
    display = runtime_state.LIVE_INFO.get(room_id, {}).get("live_time")
    changed = bool(previous == status == 1 and start and display and
                   display != start.strftime("%Y-%m-%d %H:%M:%S"))
    segment = runtime_state.STREAM_STARTS.get(room_id)
    if changed and segment is not None:
        if start < segment or start.strftime("%Y-%m-%d %H:%M:%S") < display:
            return False  # Ignore an old broadcast arriving after its replacement.
        if start == segment:
            runtime_state.LIVE_INFO[room_id]["live_time"] = start.strftime("%Y-%m-%d %H:%M:%S")
            changed = False
    if status == 1 and start is None:
        metrics_runtime.pause_concurrency(runtime_state.event_session(room_id), now)
        runtime_state.SESSION_ATTRIBUTION_PAUSED.add(room_id)
        if room_id not in runtime_state.FORCED_OFFLINE_AT and isinstance(info.get("title"), str):
            runtime_state.LIVE_INFO.setdefault(room_id, {})["title"] = info["title"]
        return False
    restored_same = False
    if status == 1 and (previous != 1 or changed):
        runtime_state.SESSION_ATTRIBUTION_PAUSED.add(room_id)
        pending = room_id in runtime_state.PENDING_SESSION_ENDS and room_id in runtime_state.CURRENT_SESSIONS
        if changed and segment is not None and room_id in runtime_state.CURRENT_SESSIONS:
            open_session = (runtime_state.CURRENT_SESSIONS[room_id], segment)
        else:
            changed = False
            open_session = None if pending else LiveSession.find_open_session(room_id, strict=True)
        if open_session and not changed:
            restore_session(open_session[0], room_id, open_session[1], now=now)
            runtime_state.CURRENT_SESSIONS[room_id] = open_session[0]
        forced_end = runtime_state.FORCED_OFFLINE_AT.get(room_id)
        if forced_end is not None and start <= forced_end:
            return True
        runtime_state.FORCED_OFFLINE_AT.pop(room_id, None)
        if open_session:
            if changed:
                # A failed SQL close must be retried before admitting events to B.
                runtime_state.LAST_STATUS[room_id] = 0
            session_id = _recover_open_session(room_id, open_session, start, now, changed=changed)
            restored_same = session_id is not None and room_id in runtime_state.RECOVERED_LIVE_AT and not changed
        else:
            ended = runtime_state.PENDING_SESSION_ENDS.get(room_id)
            resumed_at = start if ended is not None and ended < start <= now else now
            session_id = room_lifecycle.resume_interrupted_session(room_id, start, resumed_at)
            if pending and session_id is None:
                room_lifecycle.finish_live_session(
                    room_id, runtime_state.PENDING_SESSION_ENDS[room_id], lifecycle_dependencies()
                )
        if session_id is None:
            session_id = LiveSession.start_session(room_id, start, info.get("title") or "")
            if not session_id:
                return False
            runtime_state.STREAM_STARTS[room_id] = start
            runtime_state.CURRENT_SESSIONS[room_id] = session_id
            init_concurrency_cache(room_id, session_id, start, True)
            runtime_state.GUARD_FANS_QUEUE.put_nowait((room_id, session_id, "start"))
            runtime_state.ATTENTION_QUEUE.put_nowait((room_id, session_id, "start", now.date()))
        if not restored_same:
            segment_start = runtime_state.STREAM_STARTS[room_id]
            logger.info("[%s] 直播间开播，开播时间%s", room_id, segment_start.isoformat(sep=" ", timespec="seconds"))
        runtime_state.RECOVERING_ROOMS.discard(room_id)
    elif status != 1:
        if room_id in runtime_state.RECOVERING_ROOMS:
            _restore_offline_room(room_id, now)
            runtime_state.RECOVERING_ROOMS.discard(room_id)
        elif previous == 1:
            end = runtime_state.ws_end_hint(room_id) or now
            room_lifecycle.defer_live_session_finish(room_id, end, lifecycle_dependencies())
    live_info = runtime_state.LIVE_INFO.setdefault(room_id, {})
    live_info["live_time"] = start.strftime("%Y-%m-%d %H:%M:%S") if start is not None else "0000-00-00 00:00:00"
    if isinstance(info.get("title"), str):
        live_info["title"] = info["title"]
    if status == 1:
        runtime_state.SESSION_ATTRIBUTION_PAUSED.discard(room_id)
    if status == 1 and not restored_same and room_id in runtime_state.CURRENT_SESSIONS:
        runtime_state.observe_live(room_id, runtime_state.CURRENT_SESSIONS[room_id], now)
    runtime_state.LAST_STATUS[room_id] = status
    if status == 0:
        runtime_state.take_ws_buffer(room_id)
    elif room_id in runtime_state.WS_EVENT_BUFFERS:
        segment = max(start, runtime_state.STREAM_STARTS.get(room_id, start))
        if event_ingestion.release_ws_buffer(room_id, segment, now, broadcast_start=start):
            flush_pending_danmaku_for_room(room_id, runtime_state.event_session(room_id))
    return True


def _observe_room_status(room_id: int, info: dict | None, startup: StartupRooms | None,
                         pending_starts: dict[int, datetime.datetime], *, detail: bool) -> None:
    from . import room_lifecycle

    if room_id not in room_config.get_room_ids():
        return  # The room was removed while the request was in flight.
    now = _now()
    if valid_room_status(info, room_id):
        status = str(info["live_status"])
        ws_metric_sampling.compare(room_id, "status", int(status))
        if startup is not None and not startup.finished:
            if status == "1":
                startup.live_rooms.add(room_id)
            else:
                startup.live_rooms.discard(room_id)
            startup.changed.set()
        if (not detail and status == "1" and runtime_state.LAST_STATUS.get(room_id) == 1
                and room_id not in runtime_state.LOCKED_ROOM_UNTIL):
            start = reported_start(info, now)
            segment = runtime_state.STREAM_STARTS.get(room_id)
            previous = runtime_state.LIVE_INFO.get(room_id, {}).get("live_time")
            window = runtime_state.WS_EVENT_BUFFERS.get(room_id)
            if (start and segment and start > segment and previous and start.strftime("%Y-%m-%d %H:%M:%S") > previous
                    and pending_starts.get(room_id) != start and not (window and window.corroborates_restart(start))):
                # An uncorroborated batch timestamp still needs a second observation.
                metrics_runtime.pause_concurrency(runtime_state.event_session(room_id), start)
                pending_starts[room_id] = start
                runtime_state.SESSION_ATTRIBUTION_PAUSED.add(room_id)
                return
        pending_starts.pop(room_id, None)
        if not _apply_room_status(room_id, info, now):
            return  # An ambiguous restart must not expire the previous session.
    if room_id in runtime_state.PENDING_SESSION_ENDS:
        room_lifecycle.finish_expired_live_session(room_id, now, lifecycle_dependencies())


async def monitor_all_rooms_status(startup: StartupRooms | None = None) -> None:
    while True:
        if runtime_state.aiohttp_session is None:
            await asyncio.sleep(1)
            continue
        if startup is not None and not startup.inventory_ready.is_set():
            try:
                open_rooms = LiveSession.open_room_ids(room_config.get_room_ids())
            except SQLAlchemyError as exc:
                logger.warning("[LiveStatus] 读取未结束场次失败 error=%s", type(exc).__name__)
                await asyncio.sleep(3)
                continue
            runtime_state.RECOVERING_ROOMS.update(open_rooms)
            runtime_state.SESSION_ATTRIBUTION_PAUSED.update(open_rooms)
            startup.inventory_ready.set()

        break

    pending_starts = {}

    def observe(room_id, info, detail):
        try:
            _observe_room_status(room_id, info, startup, pending_starts, detail=detail)
        except Exception as exc:
            logger.error("[LiveStatus] 房间状态处理失败 room_id=%s error=%s", room_id, type(exc).__name__)

    await LiveStatusPoller(observe).run()


def _record_stream_segment(room_id: int, end_dt: datetime.datetime) -> str | None:
    start = runtime_state.STREAM_STARTS.get(room_id)
    session_id = runtime_state.CURRENT_SESSIONS.get(room_id)
    if session_id is not None and runtime_state.INVALID_DURATION_SESSIONS.get(room_id) == session_id:
        LiveSession.invalidate_duration(session_id)
    if session_id is not None:
        LiveSession.record_duration(session_id, start, end_dt)
    if start is None:
        return None
    runtime_state.STREAM_STARTS.pop(room_id, None)
    flush_pending_danmaku_for_room(room_id, runtime_state.CURRENT_SESSIONS.get(room_id), end_dt)
    total = int((end_dt - start).total_seconds())
    return f"{total // 3600:02d}:{(total % 3600) // 60:02d}:{total % 60:02d}"


def lifecycle_dependencies():
    from . import room_lifecycle
    return room_lifecycle.LifecycleDependencies(_record_stream_segment, flush_pending_danmaku_for_room, finalize_concurrency_cache, _now, init_uid_and_attention_for_room, start_client, capture_end_snapshot)


room_lock_events.configure(lifecycle_dependencies)
