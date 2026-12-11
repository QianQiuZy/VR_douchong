"""Monthly whale-dependency metrics backed by Redis until archive time."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import Final, Literal, TypedDict
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import redis

from .config import REDIS_URL
from .redis_retention import ARCHIVED_DETAIL_SECONDS, LEGACY_DETAIL_SECONDS

RevenueType = Literal["gift", "guard", "super_chat"]
_CATEGORY_FIELDS: Final[dict[RevenueType, str]] = {
    "gift": "gift_revenue",
    "guard": "guard_revenue",
    "super_chat": "super_chat_revenue",
}
_KEY_PREFIX: Final = "vr:whale:v1"
WHALE_TOTALS_PREFIX: Final = f"{_KEY_PREFIX}:totals"
_UID_PREFIX: Final = f"{_KEY_PREFIX}:uid"
_RANK_PREFIX: Final = f"{_KEY_PREFIX}:rank"
_RECEIPTS: Final = f"{_KEY_PREFIX}:retention"
_DEDUPE_PREFIX: Final = f"{_KEY_PREFIX}:dedupe"
WHALE_STATE_PREFIX: Final = f"{_KEY_PREFIX}:state"
logger = logging.getLogger(__name__)
_FINALIZE_SCRIPT: Final = """
if redis.call('HGET', KEYS[4], 'status') ~= 'archiving' then
    return 0
end
redis.call('HSET', KEYS[4], 'status', 'archived', 'retention_seconds', ARGV[2])
redis.call('HSET', KEYS[6], KEYS[3], ARGV[1])
for i = 1, 5 do redis.call('EXPIREAT', KEYS[i], ARGV[1]) end
return 1
"""

_MIGRATE_RANK: Final = """
local function ensure_rank()
    if redis.call('EXISTS', KEYS[5]) == 0 then
        local spend = redis.call('HGETALL', KEYS[2])
        for i = 1, #spend, 2 do
            if tonumber(spend[i+1]) > 0 then
                redis.call('ZADD', KEYS[5], spend[i+1], spend[i])
            end
        end
        local ttl = redis.call('PTTL', KEYS[2])
        if ttl >= 0 then redis.call('PEXPIRE', KEYS[5], ttl) end
    end
end
"""

_RECORD_SCRIPT: Final = _MIGRATE_RANK + """
if redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 1 then
    return 0
end
if redis.call('EXISTS', KEYS[3]) == 0 and redis.call('HEXISTS', KEYS[6], KEYS[3]) == 1 then
    return 0
end
ensure_rank()
local amount, category = ARGV[2], ARGV[3]
for i = 4, #ARGV, 2 do
    local uid, share = ARGV[i], ARGV[i+1]
    if uid ~= '0' then
        redis.call('HINCRBY', KEYS[2], uid, share)
        redis.call('ZADD', KEYS[5], redis.call('HGET', KEYS[2], uid), uid)
        redis.call('HINCRBY', KEYS[3], 'attributed_revenue', share)
    else
        redis.call('HINCRBY', KEYS[3], 'unattributed_revenue', share)
    end
end
redis.call('HINCRBY', KEYS[3], 'total_revenue', amount)
redis.call('HINCRBY', KEYS[3], category, amount)
redis.call('HINCRBY', KEYS[3], 'event_count', 1)
redis.call('SADD', KEYS[1], ARGV[1])
local state = redis.call('HGET', KEYS[4], 'status')
if state == 'archiving' or state == 'archived' then
    redis.call('HSET', KEYS[4], 'status', 'dirty')
end
for i = 1, 5 do redis.call('PERSIST', KEYS[i]) end
return 1
"""

_READ_SCRIPT: Final = _MIGRATE_RANK + """
local total = redis.call('HGET', KEYS[3], 'total_revenue')
if not total then return {} end
local unattributed = redis.call('HGET', KEYS[3], 'unattributed_revenue') or '0'
ensure_rank()
local n = redis.call('ZCARD', KEYS[5])
local limit = math.max(10, math.ceil(n / 100))
local rank
if tonumber(total) >= 9007199254740992 then
    rank = redis.call('HGETALL', KEYS[2])
else
    rank = redis.call('ZREVRANGE', KEYS[5], 0, limit - 1, 'WITHSCORES')
end
return {total, unattributed, n, rank}
"""

_BEGIN_SCRIPT: Final = """
local status = redis.call('HGET', KEYS[4], 'status')
local deadline = redis.call('HGET', KEYS[6], KEYS[3])
if deadline and redis.call('EXISTS', KEYS[3]) == 0 then return 0 end
if status == 'archived' and deadline then
    local previous = tonumber(redis.call('HGET', KEYS[4], 'retention_seconds') or ARGV[2])
    local retention = tonumber(ARGV[1])
    if previous > retention then
        deadline = tonumber(deadline) - previous + retention
        redis.call('HSET', KEYS[6], KEYS[3], deadline)
        redis.call('HSET', KEYS[4], 'retention_seconds', retention)
        for i = 1, 5 do redis.call('EXPIREAT', KEYS[i], deadline) end
    end
    return 0
end
redis.call('HSET', KEYS[4], 'status', 'archiving')
redis.call('PERSIST', KEYS[4])
return 1
"""

def _redis_db1_url(url: str) -> str:
    """Normalize a Redis URL so the whale cache always uses logical DB1."""
    parsed = urlsplit(url)
    query = urlencode(
        [(key, value) for key, value in parse_qsl(parsed.query, keep_blank_values=True) if key != "db"]
    )
    return urlunsplit((parsed.scheme, parsed.netloc, "/1", query, parsed.fragment))


_client = redis.Redis.from_url(_redis_db1_url(REDIS_URL), decode_responses=True)


@dataclass(frozen=True, slots=True)
class WhaleMetrics:
    """Calculated monthly concentration values in integer minor units."""

    total_revenue: int
    attributed_revenue: int
    unattributed_revenue: int
    payer_count: int
    top1_count: int
    top1_amount: int
    top1_ratio: float | None
    top5_count: int
    top5_amount: int
    top5_ratio: float | None
    top10_count: int
    top10_amount: int
    top10_ratio: float | None
    top1pct_count: int
    top1pct_amount: int
    top1pct_ratio: float | None


class WhaleDependencyPayload(TypedDict):
    status: str
    top1: float | None
    top5: float | None
    top10: float | None
    top1_percent: float | None


def calculate_whale_metrics(
    payer_spend: Mapping[int, int],
    total_revenue: int,
    unattributed_revenue: int,
) -> WhaleMetrics:
    """Calculate deterministic top-payer shares for one room-month."""
    ranked = sorted(
        ((int(uid), int(amount)) for uid, amount in payer_spend.items() if int(amount) > 0),
        key=lambda item: (-item[1], item[0]),
    )
    return _calculate_ranked(ranked, len(ranked), total_revenue, unattributed_revenue)


def _calculate_ranked(ranked, payer_count, total_revenue, unattributed_revenue) -> WhaleMetrics:
    safe_total = max(0, int(total_revenue))
    safe_unattributed = max(0, int(unattributed_revenue))
    safe_attributed = max(0, safe_total - safe_unattributed)

    def top_amount(limit: int) -> int:
        return sum(amount for _, amount in ranked[:limit])

    def ratio(amount: int) -> float | None:
        return None if safe_total == 0 else amount / safe_total

    top1_count = min(1, payer_count)
    top5_count = min(5, payer_count)
    top10_count = min(10, payer_count)
    top1pct_count = max(1, (payer_count + 99) // 100) if payer_count else 0
    top1_amount = top_amount(top1_count)
    top5_amount = top_amount(top5_count)
    top10_amount = top_amount(top10_count)
    top1pct_amount = top_amount(top1pct_count)
    return WhaleMetrics(
        total_revenue=safe_total,
        attributed_revenue=safe_attributed,
        unattributed_revenue=safe_unattributed,
        payer_count=payer_count,
        top1_count=top1_count,
        top1_amount=top1_amount,
        top1_ratio=ratio(top1_amount),
        top5_count=top5_count,
        top5_amount=top5_amount,
        top5_ratio=ratio(top5_amount),
        top10_count=top10_count,
        top10_amount=top10_amount,
        top10_ratio=ratio(top10_amount),
        top1pct_count=top1pct_count,
        top1pct_amount=top1pct_amount,
        top1pct_ratio=ratio(top1pct_amount),
    )


def _key(prefix: str, month: str, room_id: int) -> str:
    return f"{prefix}:{month}:{room_id}"


def _keys(room_id: int, month: str) -> list[str]:
    return [_key(prefix, month, room_id) for prefix in (
        _DEDUPE_PREFIX, _UID_PREFIX, WHALE_TOTALS_PREFIX, WHALE_STATE_PREFIX, _RANK_PREFIX,
    )] + [_RECEIPTS]


def record_whale_revenue(
    room_id: int,
    month: str,
    uid: int,
    amount: int,
    event_key: str,
    revenue_type: RevenueType,
    *,
    strict: bool = False,
    shares: tuple[tuple[int, int], ...] = (),
) -> bool:
    """Atomically deduplicate and add one event to the Redis month cache."""
    if room_id <= 0 or amount <= 0 or not event_key:
        return False
    category = _CATEGORY_FIELDS.get(revenue_type)
    if category is None:
        return False
    shares = shares or ((uid, amount),)
    if any(part <= 0 for _, part in shares) or sum(part for _, part in shares) != amount:
        raise ValueError("Payment shares must sum to the original amount")
    keys = _keys(room_id, month)
    try:
        result = _client.eval(
            _RECORD_SCRIPT,
            len(keys),
            *keys,
            event_key,
            str(int(amount)),
            category,
            *(value for payer, part in shares for value in (str(max(0, payer)), str(part))),
        )
    except redis.RedisError as exc:
        if strict:
            raise
        logger.error("[WhaleRedis] 记录收入失败 room_id=%s month=%s: %s", room_id, month, exc)
        return False
    return bool(int(result or 0))


def is_whale_event_recorded(room_id: int, month: str, event_key: str) -> bool | None:
    """Return whether Redis already contains an event key, or None on Redis failure."""
    if room_id <= 0 or not event_key:
        return False
    try:
        return bool(_client.sismember(_key(_DEDUPE_PREFIX, month, room_id), event_key))
    except redis.RedisError as exc:
        logger.error("[WhaleRedis] 查询去重事件失败 room_id=%s month=%s: %s", room_id, month, exc)
        return None


def get_live_whale_metrics(room_id: int, month: str) -> WhaleMetrics | None:
    """Fetch only the ranks needed for the published concentration ratios."""
    try:
        keys = _keys(room_id, month)
        result = _client.eval(_READ_SCRIPT, len(keys), *keys)
        if not result:
            return None
        total, unattributed, count, rank = result
        amounts = [(int(uid), int(Decimal(score.decode() if isinstance(score, bytes) else score))) for uid, score in zip(rank[::2], rank[1::2], strict=True)]
        if int(total) >= 2**53:
            amounts.sort(key=lambda item: (-item[1], item[0]))
        return _calculate_ranked(amounts, count, int(total), int(unattributed))
    except (redis.RedisError, TypeError, ValueError) as exc:
        logger.error("[WhaleRedis] 读取收入失败 room_id=%s month=%s: %s", room_id, month, exc)
        return None


def get_whale_state(room_id: int, month: str) -> str | None:
    """Return the Redis archive state for one room-month."""
    try:
        value = _client.hget(_key(WHALE_STATE_PREFIX, month, room_id), "status")
    except redis.RedisError as exc:
        logger.error("[WhaleRedis] 读取归档状态失败 room_id=%s month=%s: %s", room_id, month, exc)
        return None
    return value.decode() if isinstance(value, bytes) else value


def begin_whale_archive(room_id: int, month: str) -> bool:
    """Mark changed or unarchived detail as being snapshotted."""
    try:
        keys = _keys(room_id, month)
        return bool(_client.eval(_BEGIN_SCRIPT, len(keys), *keys, ARCHIVED_DETAIL_SECONDS,
                                 LEGACY_DETAIL_SECONDS))
    except redis.RedisError as exc:
        logger.error("[WhaleRedis] 标记归档中失败 room_id=%s month=%s: %s", room_id, month, exc)
        return False


def finish_whale_archive(room_id: int, month: str, archived_at: int | None = None) -> bool:
    """Schedule expiration only for the snapshot that still matches Redis."""
    import time

    try:
        keys = _keys(room_id, month)
        stamp = archived_at if archived_at is not None else int(time.time())
        return bool(_client.eval(_FINALIZE_SCRIPT, len(keys), *keys,
                                 stamp + ARCHIVED_DETAIL_SECONDS, ARCHIVED_DETAIL_SECONDS))
    except redis.RedisError as exc:
        logger.error("[WhaleRedis] 标记归档完成失败 room_id=%s month=%s: %s", room_id, month, exc)
        return False


def whale_ratio_value(value: Decimal | float | None) -> float | None:
    return None if value is None else round(float(value), 4)


def whale_dependency_payload(
    metrics: WhaleMetrics | None,
    status: str,
) -> WhaleDependencyPayload:
    """Convert metrics into the stable nested API response shape."""
    if metrics is None:
        return {
            "status": status,
            "top1": None,
            "top5": None,
            "top10": None,
            "top1_percent": None,
        }
    return {
        "status": status,
        "top1": whale_ratio_value(metrics.top1_ratio),
        "top5": whale_ratio_value(metrics.top5_ratio),
        "top10": whale_ratio_value(metrics.top10_ratio),
        "top1_percent": whale_ratio_value(metrics.top1pct_ratio),
    }
