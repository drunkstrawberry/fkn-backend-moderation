from secrets import randbelow
from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient

from main import app
from repositories.items import ItemsRepository
from repositories.users import UsersRepository
from services import audit, moderation


@pytest.fixture(autouse=True)
def model_sleep(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(moderation, "sleep", sleep)
    return sleep


@pytest.fixture(autouse=True)
def audit_log(tmp_path, monkeypatch):
    path = tmp_path / "predictions.jsonl"
    monkeypatch.setattr(audit, "AUDIT_LOG", path)
    return path


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def item_id():
    return randbelow(2**63 - 1) + 1


@pytest.fixture
async def pool():
    async with app.router.lifespan_context(app):
        yield app.state.db_pool


@pytest.fixture
async def cache(pool):
    return app.state.cache


@pytest.fixture
async def client(pool):
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as test_client:
        yield test_client


@pytest.fixture
async def stored_ad(pool, cache, item_id, request):
    is_verified, images_qty = getattr(request, "param", (False, 0))
    seller_id = randbelow(2**63 - 1) + 1
    seller = {
        "first_name": "Иван",
        "last_name": "Иванов",
        "is_verified": is_verified,
        "violations_qty": 2,
    }
    item = {
        "seller_id": seller_id,
        "name": "Велосипед",
        "description": "В хорошем состоянии",
        "category": 3,
        "images_qty": images_qty,
    }
    async with pool.acquire() as connection, connection.transaction():
        await UsersRepository(connection).create(user_id=seller_id, **seller)
        await ItemsRepository(connection).create(item_id=item_id, **item)

    try:
        yield {"id": seller_id, **seller}, {"id": item_id, "is_closed": False, **item}
    finally:
        async with pool.acquire() as connection, connection.transaction():
            await connection.execute(
                "DELETE FROM processed_events WHERE event_id IN (SELECT event_id FROM outbox WHERE key = $1)",
                str(item_id),
            )
            await connection.execute("DELETE FROM outbox WHERE key = $1", str(item_id))
            tasks = await connection.fetch(
                "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id
            )
            await cache.delete_item(item_id, [task["id"] for task in tasks])
            await connection.execute("DELETE FROM advertisements WHERE id = $1", item_id)
            await connection.execute("DELETE FROM users WHERE id = $1", seller_id)


@pytest.fixture
async def task(client, stored_ad, item_id):
    response = await client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 202
    return response.json()
