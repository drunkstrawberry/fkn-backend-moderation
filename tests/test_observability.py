import asyncio
from contextlib import AsyncExitStack
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from prometheus_client import REGISTRY
from redis.exceptions import ConnectionError

from main import app
from observability.middleware import PrometheusMiddleware
from services import moderation


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0


def test_http_labels_and_exception_cleanup():
    api = FastAPI()
    api.add_middleware(PrometheusMiddleware)

    @api.get("/moderation_result/{task_id}")
    async def get_result(task_id: int):
        return task_id

    @api.get("/broken")
    async def broken():
        raise ValueError("boom")

    client = TestClient(api, raise_server_exceptions=False)
    path = "/moderation_result/{task_id}"
    labels = {"method": "GET", "path": path}
    total = sample("http_requests_total", **labels, status="200")
    durations = sample("http_request_duration_seconds_count", **labels)
    for task_id in (1, 2):
        assert client.get(f"/moderation_result/{task_id}").status_code == 200
    assert sample("http_requests_total", **labels, status="200") - total == 2
    assert sample("http_request_duration_seconds_count", **labels) - durations == 2

    for url, route, code in [("/unknown/42", "unmatched", 404), ("/broken", "/broken", 500)]:
        labels = {"method": "GET", "path": route, "status": str(code)}
        before = sample("http_requests_total", **labels)
        active = sample("http_in_flight_requests")
        assert client.get(url).status_code == code
        assert sample("http_requests_total", **labels) - before == 1
        assert sample("http_in_flight_requests") == active


@pytest.mark.parametrize(
    ("db_ok", "redis_ok", "code", "expected"),
    [
        (True, True, 200, {"status": "ok"}),
        (False, True, 503, {"status": "unavailable", "dependency": "postgres"}),
        (True, False, 200, {"status": "degraded", "dependency": "redis"}),
    ],
)
def test_health_and_metrics_are_excluded(monkeypatch, db_ok, redis_ok, code, expected):
    pool = MagicMock()
    db = MagicMock()
    pool.acquire = AsyncMock(return_value=db)
    pool.release = AsyncMock()
    db.fetchval = AsyncMock(return_value=1, side_effect=None if db_ok else OSError)
    cache = MagicMock()
    cache.redis.ping = AsyncMock(side_effect=None if redis_ok else ConnectionError)
    monkeypatch.setattr(app.state, "db_pool", pool, raising=False)
    monkeypatch.setattr(app.state, "cache", cache, raising=False)
    client = TestClient(app)

    for path in ("/health/live", "/metrics", "/health/ready"):
        labels = {"method": "GET", "path": path}
        before = sample("http_request_duration_seconds_count", **labels)
        response = client.get(path)
        assert sample("http_request_duration_seconds_count", **labels) == before
        if path == "/health/ready":
            assert response.status_code == code
            assert response.json() == expected
        else:
            assert response.status_code == 200
            pool.acquire.assert_not_called()
            cache.redis.ping.assert_not_awaited()
    db.fetchval.assert_awaited_once_with("SELECT 1")


def test_predict_timeout(monkeypatch, model_sleep):
    monkeypatch.setattr(moderation, "MODEL_TIMEOUT_S", .005)
    monkeypatch.setattr(moderation, "MODEL_DELAY_MIN_S", .05)
    monkeypatch.setattr(moderation, "MODEL_DELAY_MAX_S", .05)
    model_sleep.side_effect = asyncio.sleep
    before = sample("model_predictions_total", result="timeout")
    duration = sample("model_prediction_duration_seconds_count")
    response = TestClient(app).post("/predict", json={
        "seller_id": 1, "is_verified_seller": False, "item_id": 42, "name": "Bike",
        "description": "Used", "category": 1, "images_qty": 0,
    })
    assert response.status_code == 503
    assert "/async_predict" in response.json()["detail"]
    assert sample("model_predictions_total", result="timeout") - before == 1
    assert sample("model_prediction_duration_seconds_count") - duration == 1


@pytest.mark.anyio
@pytest.mark.integration
async def test_simple_predict_redis_failure(client, cache, stored_ad, item_id):
    before = sample("cache_requests_total", result="error")
    with patch.object(cache.redis, "get", side_effect=ConnectionError):
        response = await client.post("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 200
    assert sample("cache_requests_total", result="error") - before == 1


@pytest.mark.anyio
@pytest.mark.integration
async def test_slow_model_releases_connection_and_cannot_reopen_item(
    client, pool, stored_ad, item_id, model_sleep
):
    async def close_during_prediction(_delay):
        assert pool.get_idle_size() == pool.get_size()
        assert (await client.post("/close", params={"item_id": item_id})).status_code == 204

    model_sleep.side_effect = close_during_prediction
    for _ in range(2):
        assert (await client.post("/simple_predict", params={"item_id": item_id})).status_code == 404
    model_sleep.assert_awaited_once()


@pytest.mark.anyio
@pytest.mark.integration
async def test_pool_exhaustion_returns_503(client, pool, item_id):
    before = sample("pg_pool_timeouts_total")
    async with AsyncExitStack() as stack:
        for _ in range(pool.get_max_size()):
            await stack.enter_async_context(pool.acquire())
        async with asyncio.timeout(1):
            response = await client.post("/simple_predict", params={"item_id": item_id})
    assert response.status_code == 503
    assert sample("pg_pool_timeouts_total") - before == 1


@pytest.mark.anyio
@pytest.mark.integration
@pytest.mark.parametrize(("scenario", "code", "label"), [
    ("failure", 500, "error"), ("slow", 503, "timeout")
])
async def test_simple_prediction_model_errors(
    client, stored_ad, item_id, model_sleep, monkeypatch, scenario, code, label
):
    if scenario == "failure":
        monkeypatch.setattr(moderation, "MODEL_FAILURE_RATE", 1)
    else:
        monkeypatch.setattr(moderation, "MODEL_TIMEOUT_S", .005)
        model_sleep.side_effect = asyncio.sleep

    before = sample("model_predictions_total", result=label)
    response = await client.post("/simple_predict", params={"item_id": item_id})
    assert response.status_code == code
    assert sample("model_predictions_total", result=label) - before == 1
