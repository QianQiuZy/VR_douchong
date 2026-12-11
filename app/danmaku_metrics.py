"""Batched danmaku sender cardinalities (DB3) and concentration snapshots (DB4)."""

from __future__ import annotations

import datetime
import logging
from dataclasses import dataclass, replace
from typing import TypedDict

import redis
from redis.backoff import NoBackoff
from redis.retry import Retry

from . import Audience, DanmakuCounts, PendingDanmaku, SenderBatch
from .api_cache_store import redis_db_url
from .config import API_CACHE_PREFIX, REDIS_URL
from .redis_retention import ARCHIVED_DETAIL_SECONDS

logger = logging.getLogger(__name__)


def _client(database: int) -> redis.Redis:
    return redis.Redis.from_url(
        redis_db_url(REDIS_URL, database),
        decode_responses=True,
        socket_connect_timeout=1,
        socket_timeout=2,
        retry=Retry(NoBackoff(), 0),
    )


users = _client(3)
ranks = _client(4)
PREFIX = f"{API_CACHE_PREFIX}:danmaku:v1"
RATIOS = {
    "top1": "danmaku_top1_ratio",
    "top5": "danmaku_top5_ratio",
    "top10": "danmaku_top10_ratio",
    "top1_percent": "danmaku_top1pct_ratio",
}
COLUMNS = ("danmaku_user_count", "danmaku_status", *RATIOS.values())


class DanmakuDependencyPayload(TypedDict):
    status: str
    top1: float | None
    top5: float | None
    top10: float | None
    top1_percent: float | None


class DanmakuCountsPayload(TypedDict):
    total: int | None
    emoticon: int | None
    captain: int | None
    admiral: int | None
    governor: int | None
    normal: int | None
    user_count: int | None


class DanmakuPayload(DanmakuCountsPayload):
    dependency: DanmakuDependencyPayload


# A room's frozen batches are always replayed in order. The token makes a lost
# response safe to retry, including after DB3 succeeded and DB4 timed out.
_RECORD_USERS = """
if redis.call('EXISTS', KEYS[2]) == 0 and redis.call('HEXISTS', KEYS[3], KEYS[2]) == 1 then return {} end
local size = redis.call('SCARD', KEYS[1])
if size < tonumber(redis.call('HGET', KEYS[2], 'users') or '0') then
    redis.call('HSET', KEYS[2], 'partial', 1)
end
if redis.call('HGET', KEYS[2], 'batch') ~= ARGV[1] then
    for i = 4, #ARGV do redis.call('SADD', KEYS[1], ARGV[i]) end
    size = redis.call('SCARD', KEYS[1])
    redis.call('HINCRBY', KEYS[2], 'total', ARGV[3])
    redis.call('HSET', KEYS[2], 'batch', ARGV[1], 'users', size)
    redis.call('PERSIST', KEYS[1])
    redis.call('PERSIST', KEYS[2])
end
return {size, redis.call('HGET', KEYS[2], 'total'), redis.call('HEXISTS', KEYS[2], 'partial')}
"""
# Detect loss before a returning sender can recreate a missing score. Keep the
# marker for the lifetime of the summary, including duplicate batches and reads.
_CHECK_RANK = """
if redis.call('ZCARD', KEYS[1]) < tonumber(redis.call('HGET', KEYS[2], 'users') or '0') then
    redis.call('HSET', KEYS[2], 'rank_partial', 1)
end
"""
_RECORD = _CHECK_RANK + """
if redis.call('EXISTS', KEYS[2]) == 0 and redis.call('HEXISTS', KEYS[3], KEYS[2]) == 1 then return end
if redis.call('HGET', KEYS[2], 'batch') == ARGV[1] then return end
local total = redis.call('HINCRBY', KEYS[2], 'total', ARGV[3])
redis.call('HINCRBY', KEYS[2], 'unattributed', ARGV[4])
for i = 5, #ARGV, 2 do
    redis.call('ZINCRBY', KEYS[1], ARGV[i+1], ARGV[i])
end
local n = redis.call('ZCARD', KEYS[1])
local pct = math.ceil(n / 100)
local scores = redis.call('ZREVRANGE', KEYS[1], 0, math.max(10, pct)-1, 'WITHSCORES')
local limits = {1, 5, 10, pct}
local fields = {'top1', 'top5', 'top10', 'top1_percent'}
for i = 1, 4 do
    local subtotal = 0
    for j = 2, math.min(limits[i]*2, #scores), 2 do
        subtotal = subtotal + tonumber(scores[j])
    end
    redis.call('HSET', KEYS[2], fields[i] .. '_count', subtotal, fields[i], tostring(subtotal / total))
end
local previous = redis.call('HGET', KEYS[2], 'state')
local state = (previous == 'archived' or previous == 'dirty') and 'dirty' or 'live'
redis.call('HSET', KEYS[2], 'batch', ARGV[1], 'users', n, 'state', state)
redis.call('PERSIST', KEYS[1])
redis.call('PERSIST', KEYS[2])
"""

_started: datetime.datetime | None = None


def tracking_start() -> datetime.datetime:
    """Persist the deployment boundary so a restart does not reset coverage."""
    global _started
    if _started is None:
        key = f"{PREFIX}:since"
        ranks.set(key, datetime.datetime.now().isoformat(), nx=True)
        _started = datetime.datetime.fromisoformat(ranks.get(key))
    return _started


def covered(start: datetime.datetime, *, cached_only: bool = False) -> bool:
    global _started
    try:
        if _started is None:
            if cached_only:
                return False
            stamp = ranks.get(f"{PREFIX}:since")
            if stamp is None:
                return False
            _started = datetime.datetime.fromisoformat(stamp)
        return start >= _started
    except redis.RedisError:
        return False


def start_tracking() -> None:
    try:
        tracking_start()
    except redis.RedisError:
        logger.warning("弹幕 UID 统计起始时间等待 Redis 恢复")


def initial_monthly_count(context) -> int | None:
    values = context.get_current_parameters()
    month = values.get("month")
    if month and not values.get("danmaku_count") and covered(month_start(month)):
        return 0
    return None


def month_start(month: str) -> datetime.datetime:
    return datetime.datetime.strptime(month, "%Y%m")


@dataclass(frozen=True, slots=True)
class Scope:
    key: str
    start: datetime.datetime
    ranked: bool = True


def record(scope: Scope, batch: SenderBatch) -> Audience | None:
    """Apply one batch; unknown UIDs contribute only to the denominator."""
    start = tracking_start()
    key = f"{PREFIX}:users:{scope.key}"
    valid = {uid: count for uid, count in batch.counts.items() if uid > 0}
    if _expired(users, f"{key}:state"):
        return None
    if scope.ranked and _expired(ranks, f"{PREFIX}:summary:{scope.key}"):
        return None
    result = users.eval(
        _RECORD_USERS, 3, key, f"{key}:state", _retention_key(),
        batch.token, 0, batch.counts.total(), *valid,
    )
    if not result:
        return None
    size, total, partial = map(int, result)
    if scope.ranked:
        summary = f"{PREFIX}:summary:{scope.key}"
        args = [item for pair in valid.items() for item in pair]
        with ranks.pipeline() as pipe:
            pipe.eval(
                _RECORD,
                3,
                f"{PREFIX}:rank:{scope.key}",
                summary,
                _retention_key(),
                batch.token,
                0,
                batch.counts.total(),
                batch.counts.total() - sum(valid.values()),
                *args,
            )
            pipe.hmget(summary, "users", "total", "rank_partial")
            n, ranked_total, rank_partial = pipe.execute()[-1]
        if n is None or ranked_total is None:
            return None
        if (not rank_partial and int(n) != size) or int(ranked_total) != total:
            return Audience(None, total)
    return Audience(size if scope.start >= start and not partial else None, total)


def _retention_key() -> str:
    return f"{PREFIX}:retention"

_SEAL = """
local count = redis.call('HGET', KEYS[2], 'total')
if not count then
    -- SQL raw counters can commit while Redis is offline. Allow the first
    -- sender batch to replay inside the retention window.
    if ARGV[3] == 'bucket' and redis.call('HEXISTS', KEYS[3], KEYS[2]) == 0
        and tonumber(redis.call('TIME')[1]) < tonumber(ARGV[2]) then return 0 end
    redis.call('HSETNX', KEYS[3], KEYS[2], '')
    return 1
end
if count ~= ARGV[1] then return 0 end
local batch = redis.call('HGET', KEYS[2], 'batch')
local previous = redis.call('HGET', KEYS[3], KEYS[2])
local ttl = redis.call('TTL', KEYS[2])
if previous ~= batch or ttl == -1 or (ttl >= 0 and tonumber(redis.call('TIME')[1]) + ttl > tonumber(ARGV[2])) then
    redis.call('HSET', KEYS[3], KEYS[2], batch)
    redis.call('EXPIREAT', KEYS[1], ARGV[2])
    redis.call('EXPIREAT', KEYS[2], ARGV[2])
end
return 1
"""
_EXPIRED = """
return redis.call('EXISTS', KEYS[1]) == 0 and redis.call('HEXISTS', KEYS[2], KEYS[1]) == 1
"""


def _expired(client, key: str) -> bool:
    return bool(client.eval(_EXPIRED, 2, key, _retention_key()))


def expire_archived(scope: str, total: int, archived_at: int, *, ranked: bool) -> bool:
    expiry = archived_at + ARCHIVED_DETAIL_SECONDS
    key = f"{PREFIX}:users:{scope}"
    users_done = users.eval(_SEAL, 3, key, f"{key}:state", _retention_key(), total, expiry,
                            "ranked" if ranked else "bucket")
    if not ranked:
        return bool(users_done)
    ranks_done = ranks.eval(_SEAL, 3, f"{PREFIX}:rank:{scope}", f"{PREFIX}:summary:{scope}",
                           _retention_key(), total, expiry)
    return bool(users_done and ranks_done)


def prepare(
    pending: PendingDanmaku, key: object, scope: Scope, counts: DanmakuCounts
) -> DanmakuCounts:
    if key in pending.retry:
        pending.results[key] = record(scope, pending.retry[key])
        del pending.retry[key]
    if key in pending.senders:
        pending.retry[key] = pending.senders.pop(key)
        pending.results[key] = record(scope, pending.retry[key])
        del pending.retry[key]
    return replace(counts, audience=pending.results.get(key))


def snapshot(scope: str) -> dict:
    fields = ranks.eval(
        _CHECK_RANK + "return redis.call('HGETALL', KEYS[2])",
        2, f"{PREFIX}:rank:{scope}", f"{PREFIX}:summary:{scope}",
    )
    return dict(zip(fields[::2], fields[1::2], strict=True))


def ratio_values(summary: dict) -> dict:
    if summary.get("rank_partial"):
        return dict.fromkeys(RATIOS)
    total = int(summary.get("total", 0))
    return {name: int(summary[f"{name}_count"]) / total if total else None for name in RATIOS}


def _counts_payload(row, *, default_total: int | None) -> DanmakuCountsPayload:
    def optional_int(name: str) -> int | None:
        value = row.get(name) if isinstance(row, dict) else getattr(row, name, None)
        return int(value) if value is not None else None

    total = optional_int("danmaku_count")
    return {
        "total": default_total if total is None else total,
        "emoticon": optional_int("emoticon_danmaku_count"),
        "captain": optional_int("captain_danmaku_count"),
        "admiral": optional_int("admiral_danmaku_count"),
        "governor": optional_int("governor_danmaku_count"),
        "normal": optional_int("normal_danmaku_count"),
        "user_count": optional_int("danmaku_user_count"),
    }


def bucket_payload(row: dict) -> DanmakuCountsPayload:
    return _counts_payload(row, default_total=0)


def report(
    row,
    scope: str,
    *,
    live: bool,
    zero: bool = False,
    partial: bool = False,
    default_total: int | None = None,
) -> DanmakuPayload:
    """Render archived SQL rows and live Redis snapshots using one contract."""
    counts = _counts_payload(row, default_total=default_total)
    count = counts["user_count"]
    stored = getattr(row, "danmaku_status", None)
    status = "unavailable"
    ratios = dict.fromkeys(RATIOS)
    if live:
        try:
            data = snapshot(scope)
            if data:
                ratios = ratio_values(data)
                totals_match = int(data["total"]) == getattr(row, "danmaku_count", 0)
                rank_partial = bool(data.get("rank_partial"))
                count_verified = totals_match and (rank_partial or count == int(data["users"]))
                status = "live" if count_verified and not rank_partial else "partial"
                if not count_verified:
                    count = None
            elif zero or (not partial and count == 0 and not getattr(row, "danmaku_count", 0)):
                status, count = "live", 0
            elif partial or stored in ("collecting", "partial"):
                status, count = "partial", None
        except redis.RedisError:
            logger.warning("弹幕占比暂不可读 scope=%s", scope)
    elif stored in ("archived", "partial"):
        status = stored
        ratios = {name: getattr(row, column, None) for name, column in RATIOS.items()}

    def ratio(name: str) -> float | None:
        value = ratios[name]
        return None if value is None else round(float(value), 4)

    counts["user_count"] = count
    return {
        **counts,
        "dependency": {
            "status": status,
            "top1": ratio("top1"),
            "top5": ratio("top5"),
            "top10": ratio("top10"),
            "top1_percent": ratio("top1_percent"),
        },
    }


def monthly_report(
    row, room_id: int, month: str, *, current: bool, empty: bool = False
) -> DanmakuPayload:
    live = not empty and (current or getattr(row, "danmaku_status", None) == "collecting")
    full_period = live and covered(month_start(month))
    zero = full_period and not getattr(row, "danmaku_count", 0)
    return report(
        row, f"month:{month}:{room_id}", live=live, zero=zero, partial=live and not full_period
    )


def session_report(row) -> DanmakuPayload:
    live = row.end_time is None or getattr(row, "danmaku_status", None) == "pending"
    return report(row, f"session:{row.id}", live=live, default_total=0)


@dataclass(frozen=True, slots=True)
class Settlement:
    key: str
    batch: str | None

    def committed(self) -> None:
        if self.batch is None:
            return
        try:
            ranks.eval(
                """
                if redis.call('HGET', KEYS[1], 'batch') == ARGV[1] then
                    redis.call('HSET', KEYS[1], 'state', 'archived')
                end
            """,
                1,
                self.key,
                self.batch,
            )
        except redis.RedisError:
            logger.warning("弹幕占比已写入 MySQL，Redis 归档标记未更新")


def settle(row, scope: str, start: datetime.datetime) -> Settlement | None:
    """Fill final columns under the caller's SQL row lock; retain live state on failure."""
    try:
        data = snapshot(scope)
        result = Settlement(f"{PREFIX}:summary:{scope}", data.get("batch"))
        if not data and row.danmaku_count:
            # Legacy totals or expired Redis detail cannot reconstruct a ranking.
            row.danmaku_status = "partial" if start < tracking_start() else "unavailable"
            if row.danmaku_status == "partial":
                row.danmaku_user_count = None
            for column in RATIOS.values():
                setattr(row, column, None)
            return result
        complete = start >= tracking_start() and int(data.get("total", 0)) == (
            row.danmaku_count or 0
        )
        rank_partial = bool(data.get("rank_partial"))
        if data and not rank_partial:
            complete = complete and row.danmaku_user_count == int(data["users"])
        row.danmaku_status = "archived" if complete and not rank_partial else "partial"
        if not complete or not data:
            row.danmaku_user_count = 0 if complete else None
        for name, value in ratio_values(data).items():
            setattr(row, RATIOS[name], value)
        return result
    except redis.RedisError:
        logger.warning("弹幕占比等待重试 scope=%s", scope)
        return None
