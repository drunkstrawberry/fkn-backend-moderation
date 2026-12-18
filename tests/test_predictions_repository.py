from unittest.mock import ANY, AsyncMock, MagicMock

import pytest

from repositories.predictions import PredictionsRepository
from repositories.tasks import ModerationTasksRepository
from schemas import ModerationResult
from storage.predictions import PredictionCache

pytestmark = pytest.mark.anyio


@pytest.fixture
def connection():
    db = MagicMock()
    db.fetchrow = AsyncMock()
    db.fetchval = AsyncMock(return_value=True)
    return db


@pytest.fixture
def repo(connection):
    pool = MagicMock()
    pool.acquire = AsyncMock(return_value=connection)
    pool.release = AsyncMock()
    return PredictionsRepository(pool, AsyncMock(spec=PredictionCache))


@pytest.fixture
def result():
    return ModerationResult(
        task_id=7, status="completed", is_violation=False, error_message=None
    )


async def test_cached_result_skips_database(repo, result):
    repo.cache.get_task.return_value = result

    assert await repo.get_result(7) == result

    repo.cache.get_task.assert_awaited_once_with(7)
    repo.pool.acquire.assert_not_called()
    repo.cache.set_task.assert_not_awaited()


async def test_cache_miss_stores_result_from_database(repo, connection, result):
    repo.cache.get_task.return_value = None
    connection.fetchrow.return_value = result.model_dump()

    assert await repo.get_result(7) == result

    repo.cache.get_task.assert_awaited_once_with(7)
    connection.fetchrow.assert_awaited_once_with(ANY, 7)
    repo.cache.set_task.assert_awaited_once_with(result)
    repo.pool.acquire.assert_awaited_once_with(timeout=0.2)
    repo.pool.release.assert_awaited_once_with(connection, timeout=2)


async def test_missing_result_is_not_cached(repo, connection):
    repo.cache.get_task.return_value = None
    connection.fetchrow.return_value = None

    assert await repo.get_result(7) is None

    connection.fetchrow.assert_awaited_once_with(ANY, 7)
    repo.cache.set_task.assert_not_awaited()


async def test_cached_false_skips_database_and_model(repo):
    repo.cache.get_item.return_value = False
    predict = AsyncMock()

    assert await repo.get_or_predict(42, predict) is False

    repo.cache.get_item.assert_awaited_once_with(42)
    repo.pool.acquire.assert_not_called()
    predict.assert_not_awaited()
    repo.cache.set_item.assert_not_awaited()


async def test_item_miss_caches_model_decision(repo, connection):
    repo.cache.get_item.return_value = None
    connection.fetchrow.return_value = {"is_verified": False, "images_qty": 0}
    predict = AsyncMock(return_value=True)

    assert await repo.get_or_predict(42, predict) is True

    repo.cache.get_item.assert_awaited_once_with(42)
    connection.fetchrow.assert_awaited_once_with(ANY, 42)
    predict.assert_awaited_once_with(False, 0)
    repo.cache.set_item.assert_awaited_once_with(42, True)


async def test_complete_invalidates_task(repo, connection):
    tasks = ModerationTasksRepository(connection, repo.cache)
    await tasks.complete(7, False)

    connection.fetchval.assert_awaited_once_with(ANY, 7, False)
    repo.cache.delete_task.assert_awaited_once_with(7)


async def test_failure_invalidates_task(repo, connection):
    tasks = ModerationTasksRepository(connection, repo.cache)
    await tasks.fail(7, 42, "Ошибка")

    connection.fetchval.assert_awaited_once_with(ANY, 7, 42, "Ошибка")
    repo.cache.delete_task.assert_awaited_once_with(7)


async def test_close_invalidates_item_and_all_its_tasks(repo, connection):
    connection.fetchval = AsyncMock(return_value=42)
    connection.fetch = AsyncMock(return_value=[{"id": 7}, {"id": 11}])

    assert await repo.close(42)

    connection.fetchval.assert_awaited_once_with(ANY, 42)
    connection.fetch.assert_awaited_once_with(ANY, 42)
    repo.cache.delete_item.assert_awaited_once_with(42, [7, 11])
