"""Daily HTTP quota, shared across clients and independent of the cache lifecycle."""

import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime
from types import SimpleNamespace

import pytest
import redis
from fastapi.testclient import TestClient

from app import api_app, config, health_events
from app.api_rate_limit import ApiRateLimiter
from app.runtime_state import SHANGHAI


IP = "203.0.113.41"
RESET = int(datetime(2027, 1, 1, 6, tzinfo=SHANGHAI).timestamp())


@pytest.mark.parametrize(("setting", "expected"), [("", 4320), ("6500", 6500), ("0", 4320)])
def test_daily_limit_from_env_file(tmp_path, setting, expected):
    path = tmp_path / ".env"
    path.write_text(f"API_DAILY_LIMIT_PER_IP={setting}\n")
    env = {**os.environ, "ENV_FILE": str(path)}
    env.pop("API_DAILY_LIMIT_PER_IP", None)
    value = subprocess.check_output(
        [sys.executable, "-c", "from app import config; print(config.API_DAILY_LIMIT_PER_IP)"],
        env=env, text=True, cwd=config.PROJECT_ROOT,
    )
    assert int(value) == expected


def test_limiter_uses_db5_over_url_path_and_query(monkeypatch):
    monkeypatch.setattr(config, "REDIS_URL", "rediss://localhost/3?db=4&socket_timeout=1")
    limiter = ApiRateLimiter()
    try:
        options = limiter.client.connection_pool.connection_kwargs
        assert options["db"] == 5
        assert options["socket_timeout"] == 1
    finally:
        limiter.client.close()


def test_default_limit_allows_4320_then_returns_429_until_reset(isolated_api_limiter, monkeypatch):
    monkeypatch.setattr(time, "time", lambda: RESET - 3600)
    monkeypatch.setattr(config, "API_CACHE_ENABLED", True)
    assert config.API_DAILY_LIMIT_PER_IP == 4320
    limiter = isolated_api_limiter
    key = f"{limiter.prefix}:daily:{IP}"
    assert limiter.retry_after(IP) == 0
    limiter.client.hincrby(key, RESET, config.API_DAILY_LIMIT_PER_IP - 2)
    assert limiter.retry_after(IP) == 0
    with closing(TestClient(api_app.app, client=(IP, 12345))) as client:
        response = client.get("/gift")
        assert response.status_code == 429
        assert response.headers["retry-after"] == "3600"
    assert int(limiter.client.hget(key, RESET)) == 4320
    assert limiter.client.expiretime(key) == RESET


def test_shared_daily_quota_is_atomic_and_isolated_by_ip_and_prefix(isolated_api_limiter, monkeypatch):
    monkeypatch.setattr(config, "API_CACHE_ENABLED", True)
    monkeypatch.setattr(config, "API_DAILY_LIMIT_PER_IP", 7)
    monkeypatch.setattr(time, "time", lambda: RESET - 60.25)
    first = isolated_api_limiter
    second = ApiRateLimiter(first.client, first.prefix)
    with ThreadPoolExecutor(max_workers=12) as pool:
        delays = list(pool.map(lambda worker: worker.retry_after(IP), [first, second] * 16))
    assert delays.count(0) == 7
    assert delays.count(61) == 25
    assert second.retry_after("203.0.113.42") == 0
    assert ApiRateLimiter(first.client, "other").retry_after(IP) == 0
    assert first.client.expiretime(f"{first.prefix}:daily:{IP}") == RESET


def test_reset_at_shanghai_six_not_midnight_or_24h_after_first_request(isolated_api_limiter, monkeypatch):
    monkeypatch.setattr(config, "API_DAILY_LIMIT_PER_IP", 1)
    monkeypatch.setattr(config, "API_CACHE_ENABLED", True)
    now = RESET - 7 * 3600
    monkeypatch.setattr(time, "time", lambda: now)
    check = isolated_api_limiter.retry_after
    assert check(IP) == 0
    now = RESET - 6 * 3600
    assert check(IP) == 21600
    now = RESET - 0.001
    assert check(IP) == 1
    now = RESET
    assert check(IP) == 0
    assert check(IP) == 86400
    now += 1.5
    assert check(IP) == 86399


@pytest.mark.parametrize("enabled", [True, False])
def test_daily_429_precedes_visibility_validation_and_auth(
    monkeypatch, isolated_room_visibility, enabled,
):
    monkeypatch.setattr(config, "API_DAILY_LIMIT_PER_IP", 2)
    monkeypatch.setattr(config, "API_CACHE_ENABLED", enabled)
    monkeypatch.setattr(time, "time", lambda: RESET - 123.4)
    if enabled:
        cache = SimpleNamespace(store=None, metrics={}, last_hot=time.monotonic())
        monkeypatch.setattr(api_app.app.state, "api_cache", cache, raising=False)
    with closing(TestClient(api_app.app, client=("127.0.0.1", 12345))) as client:
        client.headers["EO-Connecting-IP"] = IP
        assert client.post("/add/room", json={}).status_code == 401
        assert client.get("/gift/entry?room_id=1&uid=2").status_code == 400
        monkeypatch.setattr(
            isolated_room_visibility, "hidden_rooms", lambda: pytest.fail("late visibility read")
        )
        for response in (client.get("/gift/"), client.post("/delete/room", json={})):
            assert response.status_code == 429
            assert response.json() == {"error": "请求过于频繁"}
            assert response.headers["retry-after"] == "124"
            assert response.headers["cache-control"] == "no-store"
        assert health_events.events.snapshot()["totals"]["rate_limited"] == 2
        assert client.get("/health/check").status_code in (200, 503)
        client.headers["EO-Connecting-IP"] = "203.0.113.42"
        assert client.post("/add/room", json={}).status_code == 401


def test_second_limit_does_not_mask_daily_exhaustion(isolated_api_limiter, monkeypatch):
    monkeypatch.setattr(config, "API_CACHE_ENABLED", True)
    monkeypatch.setattr(config, "API_RATE_LIMIT_PER_IP", 1)
    monkeypatch.setattr(config, "API_DAILY_LIMIT_PER_IP", 3)
    monkeypatch.setattr(time, "time", lambda: RESET - 300)
    check = isolated_api_limiter.retry_after
    assert [check(IP) for _ in range(4)] == [0, 1, 300, 300]


def test_limiter_failure_blocks_business_requests_but_not_health(isolated_api_limiter, monkeypatch):
    def fail(ip):
        raise redis.ConnectionError("sensitive detail")

    monkeypatch.setattr(isolated_api_limiter, "retry_after", fail)
    with TestClient(api_app.app) as client:
        response = client.post("/add/room", json={})
        assert response.status_code == 503
        assert response.headers["retry-after"] == "1"
        assert response.headers["cache-control"] == "no-store"
        assert "sensitive detail" not in response.text
        assert "ok" in client.get("/health/check").json()
