from unittest.mock import patch

import pytest
from redis.exceptions import RedisError

from repositories.tasks import ModerationTasksRepository

pytestmark = pytest.mark.anyio


@pytest.mark.integration
async def test_close_deletes_all_results_and_disables_prediction(
    client, pool, cache, task, item_id
):
    params = {"item_id": item_id}
    completed = task["task_id"]
    async with pool.acquire() as connection, connection.transaction():
        await ModerationTasksRepository(connection, cache).complete(completed, False)
    pending = (await client.post("/async_predict", json=params)).json()["task_id"]
    await client.post("/simple_predict", params=params)
    assert await cache.get_item(item_id) is True
    for task_id in [completed, pending]:
        assert (await client.get(f"/moderation_result/{task_id}")).status_code == 200
        assert await cache.get_task(task_id) is not None

    response = await client.post("/close", params=params)

    assert response.status_code == 204
    assert await pool.fetchval("SELECT is_closed FROM advertisements WHERE id = $1", item_id)
    assert not await pool.fetchval("SELECT 1 FROM moderation_results WHERE item_id = $1", item_id)
    assert await cache.get_item(item_id) is None
    for task_id in [completed, pending]:
        assert await cache.get_task(task_id) is None
        assert (await client.get(f"/moderation_result/{task_id}")).status_code == 404
    assert (await client.post("/simple_predict", params=params)).status_code == 404
    assert (await client.post("/async_predict", json=params)).status_code == 404
    assert (await client.post("/close", params=params)).status_code == 204


@pytest.mark.integration
async def test_close_missing_item(client, item_id):
    response = await client.post("/close", params={"item_id": item_id})
    assert response.status_code == 404


@pytest.mark.integration
async def test_close_commits_if_redis_cannot_delete(client, pool, cache, task, item_id):
    path = f"/moderation_result/{task['task_id']}"
    assert (await client.get(path)).status_code == 200
    assert (await client.post("/simple_predict", params={"item_id": item_id})).status_code == 200
    with patch.object(cache.redis, "delete", side_effect=RedisError):
        response = await client.post("/close", params={"item_id": item_id})

    assert response.status_code == 204
    assert await pool.fetchval("SELECT is_closed FROM advertisements WHERE id = $1", item_id) is True
    assert not await pool.fetchval("SELECT 1 FROM moderation_results WHERE id = $1", task["task_id"])
    assert (await client.get(path)).status_code == 404
    assert (await client.post("/simple_predict", params={"item_id": item_id})).status_code == 404
    assert await cache.get_item(item_id) is None
    assert await cache.get_task(task["task_id"]) is None
