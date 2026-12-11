"""Redis-backed UID sets for payer and steel-coin deduplication."""

from __future__ import annotations

import datetime
import logging
from dataclasses import dataclass

import redis

from .config import REDIS_URL
from .redis_retention import ARCHIVED_DETAIL_SECONDS, RETAIN_SCRIPT

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class SetAddResult:
    """Result of adding one identity to a Redis set."""

    added: bool
    size: int | None
    legacy: bool = False


@dataclass(frozen=True, slots=True)
class PayerRegistration:
    """UID cardinalities returned for all active reporting scopes."""

    session: SetAddResult | None
    bucket: SetAddResult | None
    daily: SetAddResult
    monthly: SetAddResult
    steel_coin: SetAddResult | None


_client = redis.Redis.from_url(REDIS_URL, decode_responses=True)


_RECEIPTS = "vr:metrics:retention"
_STEEL_CUTOVER = "vr:steel:room-cutover"


_ADD = """
local key = KEYS[1]
local cutover = redis.call('GET', KEYS[3])
if not cutover then
    local previous = 'vr:steel:' .. ARGV[6]
    cutover = ARGV[2]
    if redis.call('EXISTS', previous) == 0 then cutover = ARGV[6] end
    redis.call('SET', KEYS[3], cutover)
end
if ARGV[3] ~= '' then
    if ARGV[3] < cutover then
        if redis.call('EXISTS', ARGV[4]) == 0 then return {0, false} end
        key = ARGV[4]
    end
end
if redis.call('EXISTS', key) == 0 and redis.call('HEXISTS', KEYS[2], key) == 1 then
    return {0, false}
end
local inserted = redis.call('SADD', key, unpack(ARGV, 7))
local added = inserted
if key == ARGV[4] and ARGV[5] ~= '' then
    local saved = redis.call('HGET', key .. ':events', ARGV[5])
    if saved then
        added = tonumber(saved)
    else
        redis.call('HSET', key .. ':events', ARGV[5], added)
    end
end
if key == ARGV[4] then
    local deadline = redis.call('HGET', KEYS[2], key)
    if deadline and inserted > 0 then
        redis.call('PERSIST', key)
        redis.call('PERSIST', key .. ':events')
    else
        local ttl = redis.call('PTTL', key)
        if ttl >= 0 and deadline then
            redis.call('EXPIREAT', key .. ':events', deadline)
        elseif ttl >= 0 then
            redis.call('PEXPIRE', key .. ':events', ttl)
        end
    end
elseif added > 0 or redis.call('HEXISTS', KEYS[2], key) == 0 then
    redis.call('PERSIST', key)
end
return {added, redis.call('SCARD', key), key}
"""


def _date_key(value: datetime.date) -> str:
    return value.strftime("%Y%m%d")


def _add_many(memberships, *, steel_date="", legacy_key="", strict=False, payment_token=""):
    from .runtime_state import SHANGHAI

    # Fresh deployments can use room scope immediately. Existing installations
    # keep today's global key until Shanghai midnight.
    today = datetime.datetime.now(SHANGHAI).date()
    tomorrow = _date_key(today + datetime.timedelta(days=1))
    try:
        with _client.pipeline(transaction=False) as pipe:
            for name, (key, members) in memberships.items():
                # Chunk opening/backfill sets too, since Redis Lua unpack has a stack limit.
                members = tuple(members)
                for i in range(0, len(members), 1000):
                    pipe.eval(_ADD, 3, key, _RECEIPTS, _STEEL_CUTOVER, key, tomorrow,
                              steel_date if name == "steel" else "", legacy_key, payment_token, _date_key(today),
                              *members[i:i + 1000])
            raw = iter(pipe.execute())
        results = {}
        for name, (_, members) in memberships.items():
            chunks = [next(raw) for _ in range(0, len(members), 1000)]
            count, keys = chunks[-1][1], chunks[-1][2:]
            results[name] = SetAddResult(
                any(chunk[0] for chunk in chunks), int(count) if count is not None else None,
                bool(keys and keys[0] == legacy_key),
            )
        return results
    except redis.RedisError as exc:
        if strict:
            raise
        logger.error("[Redis] UID登记失败 error_type=%s", type(exc).__name__)
        return {name: SetAddResult(False, None) for name in memberships}


def register_payer(
    room_id: int,
    session_id: int | None,
    bucket_index: int | None,
    uid: int | tuple[int, ...],
    event_date: datetime.date,
    month: str,
    steel_coin: bool = False,
    *,
    strict: bool = False,
    payment_token: str = "",
) -> PayerRegistration:
    """Register the paid UID in every scope in one Redis round trip."""
    day = _date_key(event_date)
    uids = (uid,) if isinstance(uid, int) else uid
    members = {
        "daily": (f"vr:payer:day:{day}:{room_id}", uids),
        "monthly": (f"vr:payer:month:{month}:{room_id}", uids),
    }
    if session_id is not None:
        members["session"] = (f"vr:payer:session:{session_id}", uids)
        if bucket_index is not None:
            members["bucket"] = (f"vr:payer:bucket:{session_id}:{bucket_index}", uids)
    if steel_coin:
        members["steel"] = (f"vr:steel:{day}:{room_id}", uids)
    result = _add_many(members, steel_date=day, legacy_key=f"vr:steel:{day}",
                       strict=strict, payment_token=payment_token)
    return PayerRegistration(result.get("session"), result.get("bucket"), result["daily"],
                             result["monthly"], result.get("steel"))


def expire_archived(scopes: dict[str, tuple[int, int]]) -> set[str]:
    """Only a new committed archive for a changed set sets a new deadline."""

    with _client.pipeline(transaction=False) as pipe:
        for key, (count, archived_at) in scopes.items():
            deadline = archived_at + ARCHIVED_DETAIL_SECONDS
            pipe.eval(RETAIN_SCRIPT, 2, key, _RECEIPTS, deadline, count)
        return {key for key, applied in zip(scopes, pipe.execute(), strict=True) if applied}


def restore_session_payers(session_id: int, last_bucket: int, expected: int) -> None:
    """Older collectors deleted the session set on exit but retained its bucket sets."""
    if expected <= 0:
        return
    key = f"vr:payer:session:{session_id}"
    try:
        if _client.scard(key) >= expected:
            return
        sources = [key, *(f"vr:payer:bucket:{session_id}:{i}" for i in range(last_bucket + 1))]
        with _client.pipeline(transaction=True) as pipe:
            pipe.sunionstore(key, sources)
            pipe.persist(key)
            restored, _ = pipe.execute()
        if restored < expected:
            logger.warning("[Redis] 旧场次付费 UID 明细不完整 session_id=%s recovered=%s expected=%s",
                           session_id, restored, expected)
    except redis.RedisError as exc:
        logger.warning("[Redis] 恢复场次付费集合失败 session_id=%s error=%s", session_id, type(exc).__name__)


def opening_payer_sizes(session_id: int, groups) -> tuple[int, dict[int, int]]:
    """Replay only the session and bucket memberships. SADD is safe to retry."""
    buckets = {target.bucket_index: group.uids for target, group in groups.items() if group.uids}
    if not buckets:
        return 0, {}
    session_key = f"vr:payer:session:{session_id}"
    memberships = {session_key: set().union(*buckets.values())}
    memberships.update({f"vr:payer:bucket:{session_id}:{i}": uids for i, uids in buckets.items()})
    results = _add_many({key: (key, members) for key, members in memberships.items()}, strict=True)
    return results[session_key].size or 0, {
        index: results[f"vr:payer:bucket:{session_id}:{index}"].size or 0 for index in buckets
    }
