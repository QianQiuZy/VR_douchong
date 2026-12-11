"""Session-relative 15-minute accumulation and persistence."""

from __future__ import annotations

import datetime
import logging
import sqlite3
import threading
from collections import deque
from dataclasses import dataclass, replace
from decimal import Decimal
from uuid import uuid4

from .concurrency_integral import ConcurrencyIntegral, VALID_MS, milliseconds
from .data_types import money

from redis import RedisError
from sqlalchemy.exc import SQLAlchemyError

from . import DanmakuBucketTarget, DanmakuCounts, opening_payment_journal, rounded_concurrency, runtime_state
from .models import LiveSession, LiveSession15mStats
from .opening_payment_journal import OpeningPayments
from .redis_metrics import opening_payer_sizes, restore_session_payers
from .repositories.history import notify_history_change
from .repositories.session_15m import read_open_metrics, save_opening_payments
from .ws_event_buffer import BucketPayments

logger = logging.getLogger(__name__)

BUCKET_SECONDS = 15 * 60


@dataclass(slots=True)  # MUTABLE_OK
class _Bucket:
    """Mutable accumulator for one session-relative interval."""

    session_id: int
    room_id: int
    month: str
    bucket_index: int
    start_time: datetime.datetime
    gift: Decimal = Decimal(0)
    guard: Decimal = Decimal(0)
    super_chat: Decimal = Decimal(0)
    blind_box_count: int = 0
    blind_box_profit: int = 0
    integral: ConcurrencyIntegral | None = None
    area_ms: int = 0
    covered_ms: int = 0
    until_ms: int | None = None
    concurrency_total: int = 0
    sample_count: int = 0
    max_concurrency: int = 0
    payer_count: int = 0
    dirty: bool = False
    payment_dirty: bool = False
    included_payment_token: str | None = None

    @property
    def end_time(self) -> datetime.datetime:
        """Return the scheduled end of this interval."""
        return self.start_time + datetime.timedelta(seconds=BUCKET_SECONDS)

    def has_data(self) -> bool:
        """Return whether this interval has anything worth persisting."""
        return bool(
            self.gift
            or self.guard
            or self.super_chat
            or self.blind_box_count
            or self.blind_box_profit
            or self.covered_ms
            or self.sample_count
            or self.payer_count
        )


_buckets: dict[int, _Bucket] = {}
_lock = threading.RLock()
_failed_writes: dict[tuple[int, int], tuple[_Bucket, datetime.datetime]] = {}


_opening_payments: dict[int, deque[OpeningPayments]] = {}


def load_opening_payments() -> None:
    """Restore the FIFO before collection, checkpointing or archive work starts."""
    with _lock:
        _opening_payments.update(opening_payment_journal.load())


def pending_payment_rooms() -> set[int]:
    with _lock:
        return set(_opening_payments)


def queue_opening_payments(session_id: int, groups: dict[DanmakuBucketTarget, BucketPayments]) -> None:
    with _lock:
        bucket = _buckets[session_id]
        _buckets[session_id] = _advance(bucket, max(group.last_event for group in groups.values()))
        queue = _opening_payments.setdefault(bucket.room_id, deque())
        queue.append(OpeningPayments(session_id, uuid4().hex, groups))
        _write_opening_payments(bucket.room_id)


def _write_opening_payments(room_id: int) -> None:
    queue = _opening_payments[room_id]
    try:
        opening_payment_journal.store(room_id, queue)
    except (OSError, sqlite3.Error) as exc:
        logger.error("[WS] 开播付费批次暂存失败，保留内存重试 room_id=%s error=%s", room_id, type(exc).__name__)
        return
    while queue:
        batch = queue[0]
        sid = batch.session_id
        try:
            session_size, sizes = opening_payer_sizes(sid, batch.groups)
            save_opening_payments(sid, room_id, batch.token, batch.groups, session_size, sizes)
            opening_payment_journal.acknowledge(batch.token)
        except (RedisError, SQLAlchemyError, sqlite3.Error, OSError) as exc:
            logger.error("[WS] 开播付费统计待重试 room_id=%s session_id=%s error=%s", room_id, sid, type(exc).__name__)
            return
        for target, group in batch.groups.items():
            # Checkpoints replace absolute totals. Carry the same deltas into any
            # dirty or retained snapshot so a later write cannot erase the replay.
            failed = _failed_writes.get((sid, target.bucket_index))
            for bucket in (_buckets.get(sid), failed[0] if failed else None):
                if bucket is None or bucket.bucket_index != target.bucket_index:
                    continue
                if bucket.included_payment_token == batch.token:
                    continue  # A restored SQL snapshot already includes this unacknowledged batch.
                for field, delta in group.amounts.items():
                    if field in ("gift", "guard", "super_chat"):
                        delta = money(field, delta)
                    setattr(bucket, field, getattr(bucket, field) + delta)
                bucket.payer_count = max(bucket.payer_count, sizes.get(target.bucket_index, 0))
        queue.popleft()
        notify_history_change(next(iter(batch.groups)).month)
    del _opening_payments[room_id]


def start_session(session_id: int, room_id: int, start_time: datetime.datetime,
                  *, integrated: bool = False) -> None:
    """Create the first interval for a newly observed session."""
    state = ConcurrencyIntegral(milliseconds(start_time) + VALID_MS) if integrated else None
    with _lock:
        _ = _buckets.setdefault(
            session_id,
            _Bucket(session_id, room_id, start_time.strftime("%Y%m"), 0, start_time, integral=state),
        )


def restore_session(session_id: int, room_id: int, start_time: datetime.datetime,
                    *, now: datetime.datetime | None = None) -> None:
    """Restore absolute bucket totals once, before accepting events for an open session."""
    with _lock:
        if session_id in _buckets:
            return
        bucket = _Bucket(session_id, room_id, start_time.strftime("%Y%m"), 0, start_time)
        restored_at = now or datetime.datetime.now(runtime_state.SHANGHAI).replace(tzinfo=None)
        if runtime_state.LAST_LIVE_OBSERVATIONS.get(session_id, restored_at) > restored_at:
            runtime_state.LAST_LIVE_OBSERVATIONS[session_id] = restored_at
        latest, total, samples, maximum, payers, integration = read_open_metrics(
            LiveSession15mStats, LiveSession, session_id, room_id if room_id in _opening_payments else None,
            restored_at=restored_at,
        )
        weighted, area, covered, until = integration
        if weighted:
            bucket.integral = ConcurrencyIntegral(
                due_ms=milliseconds(restored_at) + VALID_MS, area=int(area or 0),
                covered_ms=int(covered or 0), samples=samples, maximum=maximum,
                settled_ms=int(until or 0),
            )
        if latest is not None:
            row, subtotal, included_token = latest
            # Pre-upgrade rows lack a poll checkpoint. Only metric-bearing
            # intervals are considered here (danmaku-only rows have a scheduled end).
            observed_end = min(row.end_time, restored_at)
            runtime_state.LAST_LIVE_OBSERVATIONS.setdefault(session_id, observed_end)
            saved = _Bucket(
                session_id, room_id, row.month, row.bucket_index, row.start_time,
                gift=row.gift, guard=row.guard, super_chat=row.super_chat,
                blind_box_count=row.blind_box_count, blind_box_profit=row.blind_box_profit,
                concurrency_total=int(subtotal or 0), sample_count=row.sample_count,
                max_concurrency=row.max_concurrency or 0, payer_count=row.payer_count,
                included_payment_token=included_token, integral=bucket.integral,
                area_ms=row.concurrency_area_ms or 0, covered_ms=row.concurrency_covered_ms or 0,
                until_ms=row.concurrency_until_ms,
            )
            # MySQL DATETIME can round a partial second up to the bucket boundary.
            partial = saved.until_ms is not None and saved.until_ms < milliseconds(saved.end_time)
            bucket = saved if partial or observed_end < saved.end_time else _new_bucket(saved)
        restore_session_payers(session_id, bucket.bucket_index, payers)
        if not weighted:
            runtime_state.CONCURRENCY_CACHE[room_id] = {
                "session_id": session_id, "total": total, "samples": samples, "max": maximum,
            }
        _buckets[session_id] = bucket


def session_month(session_id: int) -> str | None:
    """Reuse the known parent month when marking a payer-count write."""
    with _lock:
        bucket = _buckets.get(session_id)
        return bucket.month if bucket is not None else None


def current_bucket_index(
    session_id: int | None,
    event_time: datetime.datetime | None = None,
) -> int | None:
    """Return the session-relative bucket index for an event timestamp."""
    if session_id is None:
        return None
    with _lock:
        bucket = _buckets.get(session_id)
        if bucket is None:
            return None
        if event_time is None:
            return bucket.bucket_index
        elapsed = int((event_time - bucket.start_time).total_seconds())
        return max(0, bucket.bucket_index + elapsed // BUCKET_SECONDS)


def _new_bucket(previous: _Bucket) -> _Bucket:
    return _Bucket(
        previous.session_id,
        previous.room_id,
        previous.month,
        previous.bucket_index + 1,
        previous.end_time, integral=previous.integral,
    )


def _flush(bucket: _Bucket, end_time: datetime.datetime) -> bool:
    if not bucket.has_data():
        return True
    total, weight = bucket.concurrency_total, bucket.sample_count
    if bucket.integral is not None:
        total, weight = bucket.area_ms, bucket.covered_ms
    average = rounded_concurrency(total / weight) if weight else None
    if not LiveSession15mStats.upsert(
        session_id=bucket.session_id,
        room_id=bucket.room_id,
        month=bucket.month,
        bucket_index=bucket.bucket_index,
        start_time=bucket.start_time,
        end_time=max(bucket.start_time, end_time),
        gift=bucket.gift,
        guard=bucket.guard,
        super_chat=bucket.super_chat,
        blind_box_count=bucket.blind_box_count,
        blind_box_profit=bucket.blind_box_profit,
        danmaku_count=0,
        captain_danmaku_count=0,
        admiral_danmaku_count=0,
        governor_danmaku_count=0,
        normal_danmaku_count=0,
        avg_concurrency=average,
        max_concurrency=bucket.max_concurrency if bucket.sample_count or bucket.covered_ms else None,
        sample_count=bucket.sample_count,
        concurrency_total=bucket.concurrency_total if bucket.integral is None else None,
        concurrency_area_ms=bucket.area_ms if bucket.integral is not None else None,
        concurrency_covered_ms=bucket.covered_ms if bucket.integral is not None else None,
        concurrency_until_ms=bucket.until_ms,
        payer_count=bucket.payer_count,
        preserve_payments=not bucket.payment_dirty,
    ):
        logger.error(
            "[LiveSession15m] 区间写入失败 session_id=%s bucket=%s",
            bucket.session_id,
            bucket.bucket_index,
        )
        return False
    return True


def _save_bucket(bucket: _Bucket, end_time: datetime.datetime) -> None:
    key = (bucket.session_id, bucket.bucket_index)
    if bucket.room_id in _opening_payments:
        if bucket.has_data():
            _failed_writes[key] = (replace(bucket), end_time)
        return
    if _flush(bucket, end_time):
        bucket.dirty = False
        _failed_writes.pop(key, None)
    else:
        _failed_writes[key] = (replace(bucket), end_time)


def retry_failed_buckets() -> None:
    with _lock:
        for room_id in tuple(_opening_payments):
            _write_opening_payments(room_id)
        _write_pending_buckets()


def _write_pending_buckets(session_id: int | None = None) -> None:
    for key, (bucket, end_time) in tuple(_failed_writes.items()):
        if session_id is not None and key[0] != session_id:
            continue
        if bucket.room_id not in _opening_payments and _flush(bucket, end_time):
            del _failed_writes[key]


def _settle(bucket: _Bucket, at: datetime.datetime) -> None:
    state = bucket.integral
    if state is None or state.value is None:
        return
    area, elapsed = state.settle(milliseconds(at))
    if elapsed:
        bucket.area_ms += area
        bucket.covered_ms += elapsed
        bucket.max_concurrency = max(bucket.max_concurrency, state.value)
        bucket.until_ms = state.settled_ms
        bucket.dirty = True


def session_integral(session_id: int | None) -> ConcurrencyIntegral | None:
    bucket = _buckets.get(session_id)
    return bucket.integral if bucket is not None else None


def observe_concurrency(session_id: int, at: datetime.datetime, value: int, *, websocket: bool) -> None:
    with _lock:
        bucket = _buckets.get(session_id)
        if bucket is None or bucket.integral is None:
            return
        state = bucket.integral
        stamp = milliseconds(at)
        if stamp < state.settled_ms or at < bucket.start_time:
            return
        bucket = _buckets[session_id] = _advance(bucket, at, defer_write=True)
        _settle(bucket, at)
        state.observe(stamp, value, websocket=websocket)
        bucket.sample_count += 1
        bucket.max_concurrency = max(bucket.max_concurrency, value)
        bucket.until_ms = stamp
        bucket.dirty = True


def pause_concurrency(session_id: int | None, at: datetime.datetime) -> None:
    with _lock:
        state = session_integral(session_id)
        if state is not None:
            bucket = _buckets[session_id] = _advance(_buckets[session_id], at)
            _settle(bucket, at)
            state.value = None
            state.generation += 1


def concurrency_snapshot(
    room_id: int, session_id: int | None, at: datetime.datetime | None = None,
) -> tuple[float | None, int | None, int | None] | None:
    """Read an average, peak and fresh current value without advancing the accumulator."""
    with _lock:
        state = session_integral(session_id)
        if state is not None:
            now = at or datetime.datetime.now(runtime_state.SHANGHAI).replace(tzinfo=None)
            return state.snapshot(milliseconds(now))
        cache = (runtime_state.CONCURRENCY_CACHE.get(room_id) or {}).copy()
        if session_id is None or cache.get("session_id") != session_id:
            return None
        count = cache.get("samples", 0)
        if not count:
            return None, None, None
        return cache.get("total", 0) / count, cache.get("max", 0), cache.get("last")


def active_concurrency(room_id: int, session_id: int | None):
    if session_id is None or session_id != runtime_state.CURRENT_SESSIONS.get(room_id):
        return None
    snapshot = concurrency_snapshot(room_id, session_id)
    if snapshot is None:
        return None
    average, maximum, current = snapshot
    if runtime_state.LAST_STATUS.get(room_id) != 1 or runtime_state.event_session(room_id) is None:
        current = None
    return rounded_concurrency(average), maximum, current


def live_concurrency_fields(room_id, session_id, end_time, average, maximum, *, lookup=active_concurrency):
    """Use the same session snapshot for cached and direct report variants."""
    snapshot = lookup(room_id, session_id) if end_time is None else None
    average, maximum, current = snapshot or (rounded_concurrency(average), maximum, None)
    return {"avg_concurrency": average, "max_concurrency": maximum, "current_concurrency": current}


def _advance(bucket: _Bucket, event_time: datetime.datetime, *, defer_write: bool = False) -> _Bucket:
    while event_time >= bucket.end_time:
        _settle(bucket, bucket.end_time)
        if defer_write:
            # WS dispatch must not wait for SQL when a sample crosses the boundary.
            if bucket.has_data():
                _failed_writes[bucket.session_id, bucket.bucket_index] = (replace(bucket), bucket.end_time)
        else:
            _save_bucket(bucket, bucket.end_time)
        bucket = _new_bucket(bucket)
    return bucket


def record_payment(
    session_id: int,
    event_time: datetime.datetime,
    gift: Decimal = Decimal(0),
    guard: Decimal = Decimal(0),
    super_chat: Decimal = Decimal(0),
    blind_box_count: int = 0,
    blind_box_profit: int = 0,
    payer_added: bool = False,
) -> None:
    """Add one paid event to its session-relative interval."""
    with _lock:
        bucket = _buckets.get(session_id)
        if bucket is None:
            return
        bucket = _advance(bucket, event_time)
        bucket.gift += money("gift", gift)
        bucket.guard += money("guard", guard)
        bucket.super_chat += money("super_chat", super_chat)
        bucket.payment_dirty = True
        bucket.blind_box_count += int(blind_box_count)
        bucket.blind_box_profit += int(blind_box_profit)
        bucket.payer_count += int(payer_added)
        bucket.dirty = True
        _buckets[session_id] = bucket


def record_concurrency(
    session_id: int,
    event_time: datetime.datetime,
    concurrency: int,
) -> None:
    """Add one concurrency sample to its session-relative interval."""
    with _lock:
        bucket = _buckets.get(session_id)
        if bucket is None:
            return
        bucket = _advance(bucket, event_time)
        value = int(concurrency)
        bucket.concurrency_total += value
        bucket.sample_count += 1
        bucket.max_concurrency = max(bucket.max_concurrency, value)
        bucket.dirty = True
        _buckets[session_id] = bucket


def danmaku_bucket_target(
    session_id: int,
    event_time: datetime.datetime,
) -> DanmakuBucketTarget | None:
    with _lock:
        bucket = _buckets.get(session_id)
        if bucket is None:
            return None
        session_start = bucket.start_time - datetime.timedelta(
            seconds=bucket.bucket_index * BUCKET_SECONDS
        )
        elapsed = max(0, int((event_time - session_start).total_seconds()))
        bucket_index = elapsed // BUCKET_SECONDS
        start_time = session_start + datetime.timedelta(seconds=bucket_index * BUCKET_SECONDS)
        target = DanmakuBucketTarget(
            session_id=session_id,
            room_id=bucket.room_id,
            month=bucket.month,
            bucket_index=bucket_index,
            start_time=start_time,
            end_time=start_time + datetime.timedelta(seconds=BUCKET_SECONDS),
        )
        return target


def record_danmaku(
    session_id: int,
    event_time: datetime.datetime,
    counts: DanmakuCounts,
) -> bool:
    target = danmaku_bucket_target(session_id, event_time)
    if target is None:
        return False
    return LiveSession15mStats.add_danmaku_counts(target, counts)


def checkpoint_session(session_id: int, when: datetime.datetime) -> None:
    """Save absolute values. Both repeated saves and subsequent recovery are idempotent."""
    with _lock:
        bucket = _buckets.get(session_id)
        if bucket is not None:
            _write_pending_buckets(session_id)
            bucket = _advance(bucket, when)
            _settle(bucket, when)
            _buckets[session_id] = bucket
            if bucket.dirty:
                _save_bucket(bucket, when)


def flush_session(session_id: int | None, end_time: datetime.datetime) -> None:
    """Save the last interval at the actual end of the live session."""
    if session_id is None:
        return
    with _lock:
        bucket = _buckets.get(session_id)
        if bucket is not None:
            _write_pending_buckets(session_id)
            bucket = _buckets[session_id] = _advance(bucket, end_time)
            _settle(bucket, end_time)
            _save_bucket(bucket, end_time)
            if bucket.integral is not None and any(sid == session_id for sid, _ in _failed_writes):
                raise SQLAlchemyError(f"Concurrency checkpoint pending for session {session_id}")
            del _buckets[session_id]
