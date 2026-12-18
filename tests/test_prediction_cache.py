import asyncio
from unittest.mock import patch

import pytest
from redis.exceptions import RedisError

from schemas import ModerationResult
from storage import predictions
from storage.predictions import PENDING_TTL, RESULT_TTL, item_key, task_key

pytestmark = pytest.mark.anyio


@pytest.mark.parametrize(
    ("status", "decision", "error", "ttl"),
    [
        ("pending", None, None, PENDING_TTL),
        ("completed", False, None, RESULT_TTL),
        ("failed", None, "Ошибка", RESULT_TTL),
    ],
)
@pytest.mark.integration
async def test_task_read_write_ttl_and_delete(cache, task, status, decision, error, ttl):
    task_id = task["task_id"]
    result = ModerationResult(
        task_id=task_id, status=status, is_violation=decision, error_message=error
    )
    assert await cache.get_task(task_id) is None

    await cache.set_task(result)
    assert await cache.get_task(task_id) == result
    assert 0 < await cache.redis.ttl(task_key(task_id)) <= ttl

    await cache.delete_task(task_id)
    assert not await cache.redis.exists(task_key(task_id))


@pytest.mark.integration
async def test_item_and_task_keys_do_not_collide(cache, item_id, monkeypatch):
    result = ModerationResult(
        task_id=item_id, status="completed", is_violation=True, error_message=None
    )
    monkeypatch.setattr(predictions, "RESULT_TTL", 1)
    try:
        await cache.set_item(item_id, False)
        await cache.set_task(result)
        assert await cache.get_item(item_id) is False
        assert await cache.get_task(item_id) == result

        await cache.delete_item(item_id, [])
        assert not await cache.redis.exists(item_key(item_id))
        assert await cache.get_task(item_id) == result

        await asyncio.sleep(1.1)
        assert await cache.get_task(item_id) is None
    finally:
        await cache.delete_item(item_id, [item_id])


@pytest.mark.integration
async def test_second_simple_prediction_skips_model(client, stored_ad, item_id, cache, model_sleep):
    for _ in range(2):
        response = await client.post("/simple_predict", params={"item_id": item_id})
        assert response.status_code == 200
        assert response.json() is True

    model_sleep.assert_awaited_once()
    assert await cache.get_item(item_id) is True
    assert 0 < await cache.redis.ttl(item_key(item_id)) <= RESULT_TTL


@pytest.mark.integration
async def test_redis_outage_still_returns_database_result(client, cache, task):
    with (
        patch.object(cache.redis, "get", side_effect=RedisError),
        patch.object(cache.redis, "set", side_effect=RedisError),
    ):
        response = await client.get(f"/moderation_result/{task['task_id']}")

    assert response.status_code == 200
    assert response.json()["status"] == "pending"
