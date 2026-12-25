"""Shared Redis DB5 admission for all business APIs, before visibility and cache reads."""

import anyio
import redis
from redis.backoff import NoBackoff
from redis.retry import Retry
from starlette.requests import Request
from starlette.responses import JSONResponse

from . import config
from .api_cache_http import API_PATHS, client_ip
from .api_cache_store import FaultLog, redis_db_url


# Redis TIME supplies both clocks. Shanghai 06:00 is 22:00 UTC the preceding day.
# Key the counter field by its deadline so even a key still visible at the exact
# expiry millisecond cannot carry yesterday's quota into the new day.
_ADMIT = """
local t = redis.call('TIME')
local seconds = tonumber(t[1])
local remaining = 86400 - ((seconds + (8 - 6) * 3600) % 86400)
local reset_at = seconds + remaining
local daily_limit = tonumber(ARGV[1])
local used = tonumber(redis.call('HGET', KEYS[1], reset_at) or '0')
if used >= daily_limit then return remaining end

-- Count incoming requests, including those rejected by the rolling second.
local count = redis.call('HINCRBY', KEYS[1], reset_at, 1)
if count == 1 then redis.call('EXPIREAT', KEYS[1], reset_at) end
local per_second = tonumber(ARGV[2])
if per_second == 0 then return 0 end
local now = seconds * 1000000 + tonumber(t[2])
redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', now - 1000000)
if redis.call('ZCARD', KEYS[2]) >= per_second then
    if count >= daily_limit then return remaining end
    return 1
end
redis.call('ZADD', KEYS[2], now, reset_at .. ':' .. count)
redis.call('EXPIRE', KEYS[2], 2)
return 0
"""


class ApiRateLimiter:
    def __init__(self, client=None, prefix: str | None = None):
        self.client = client if client is not None else redis.Redis.from_url(
            redis_db_url(config.REDIS_URL, 5),
            socket_connect_timeout=2,
            socket_timeout=2,
            # An ambiguous timeout must not replay a counted request.
            retry=Retry(NoBackoff(), 0),
        )
        self.prefix = prefix or config.API_CACHE_PREFIX
        self.faults = FaultLog()
        self._admit = self.client.register_script(_ADMIT)

    def retry_after(self, ip: str) -> int:
        """Return zero for admission, otherwise whole seconds until retry."""
        return self._admit(
            keys=[f"{self.prefix}:daily:{ip}", f"{self.prefix}:ip:{ip}"],
            args=[
                config.API_DAILY_LIMIT_PER_IP,
                config.API_RATE_LIMIT_PER_IP if config.API_CACHE_ENABLED else 0,
            ],
        )


limiter = ApiRateLimiter()


class RateLimitMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"].rstrip("/") not in API_PATHS:
            return await self.app(scope, receive, send)
        try:
            delay = await anyio.to_thread.run_sync(limiter.retry_after, client_ip(Request(scope)))
        except redis.RedisError as exc:
            limiter.faults.record("rate-limit", exc)
            response = JSONResponse(
                {"error": "接口限流服务暂不可用"},
                status_code=503,
                headers={"Retry-After": "1", "Cache-Control": "no-store"},
            )
        else:
            if not delay:
                return await self.app(scope, receive, send)
            response = JSONResponse(
                {"error": "请求过于频繁"},
                status_code=429,
                headers={"Retry-After": str(delay), "Cache-Control": "no-store"},
            )
        return await response(scope, receive, send)
