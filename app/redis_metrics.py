"""Redis-backed UID sets for payer and steel-coin deduplication."""

from __future__ import annotations

import datetime
import logging
from dataclasses import dataclass

import redis

from .config import REDIS_KEY_TTL_SECONDS, REDIS_URL

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class SetAddResult:
    """Result of adding one identity to a Redis set."""

    added: bool
    size: int | None


@dataclass(frozen=True, slots=True)
class PayerRegistration:
    """UID cardinalities returned for all active reporting scopes."""

    session: SetAddResult | None
    bucket: SetAddResult | None
    daily: SetAddResult
    monthly: SetAddResult
    steel_coin: SetAddResult | None


_client = redis.Redis.from_url(REDIS_URL, decode_responses=True)


def _add(key: str, member: int) -> SetAddResult:
    try:
        added = bool(_client.sadd(key, str(member)))
        _ = _client.expire(key, REDIS_KEY_TTL_SECONDS)
        return SetAddResult(added, int(_client.scard(key)))
    except redis.RedisError as exc:
        logger.error("[Redis] UID去重失败 key=%s: %s", key, exc)
        return SetAddResult(False, None)


def _date_key(value: datetime.date) -> str:
    return value.strftime("%Y%m%d")


def register_payer(
    room_id: int,
    session_id: int | None,
    bucket_index: int | None,
    uid: int,
    event_date: datetime.date,
    month: str,
    steel_coin: bool = False,
) -> PayerRegistration:
    """Register one UID at session, bucket, room-day, and room-month scopes."""
    session_result = None
    bucket_result = None
    if session_id is not None:
        session_result = _add(f"vr:payer:session:{session_id}", uid)
        if bucket_index is not None:
            bucket_result = _add(f"vr:payer:bucket:{session_id}:{bucket_index}", uid)
    daily_result = _add(f"vr:payer:day:{_date_key(event_date)}:{room_id}", uid)
    monthly_result = _add(f"vr:payer:month:{month}:{room_id}", uid)
    steel_result = None
    if steel_coin:
        steel_result = _add(f"vr:steel:{_date_key(event_date)}", uid)
    return PayerRegistration(session_result, bucket_result, daily_result, monthly_result, steel_result)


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
            pipe.expire(key, REDIS_KEY_TTL_SECONDS)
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
    with _client.pipeline(transaction=True) as pipe:
        for key, members in memberships.items():
            pipe.sadd(key, *members)
            pipe.expire(key, REDIS_KEY_TTL_SECONDS)
            pipe.scard(key)
        sizes = pipe.execute()[2::3]
    return sizes[0], dict(zip(buckets, sizes[1:], strict=True))


def delete_session_keys(session_id: int) -> None:
    """Delete the long-lived session set after a session has been closed."""
    try:
        _ = _client.delete(f"vr:payer:session:{session_id}")
    except redis.RedisError as exc:
        logger.warning("[Redis] 清理场次UID集合失败 session_id=%s: %s", session_id, exc)
