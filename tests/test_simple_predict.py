from secrets import randbelow
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient

from main import app
from repositories.items import ItemsRepository
from repositories.users import UsersRepository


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
async def client(pool):
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as test_client:
        yield test_client


@pytest.fixture
async def stored_ad(pool, item_id, request):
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
        yield {"id": seller_id, **seller}, {"id": item_id, **item}
    finally:
        async with pool.acquire() as connection, connection.transaction():
            await connection.execute("DELETE FROM items WHERE id = $1", item_id)
            await connection.execute("DELETE FROM users WHERE id = $1", seller_id)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("stored_ad", "expected"),
    [((False, 0), True), ((False, 1), False), ((True, 0), False)],
    indirect=["stored_ad"],
)
async def test_simple_predict_uses_stored_features(client, item_id, stored_ad, expected):
    response = await client.post("/simple_predict", params={"item_id": item_id})

    assert response.status_code == 200
    assert response.json() is expected


@pytest.mark.anyio
async def test_simple_predict_returns_404_for_missing_item(client, item_id):
    response = await client.post("/simple_predict", params={"item_id": item_id})

    assert response.status_code == 404
    assert response.json() == {"detail": "Объявление не найдено"}


@pytest.mark.anyio
async def test_simple_predict_returns_500_when_lookup_fails(client, item_id):
    with patch.object(ItemsRepository, "get_prediction_data", side_effect=RuntimeError):
        response = await client.post("/simple_predict", params={"item_id": item_id})

    assert response.status_code == 500
    assert response.json() == {"detail": "Не удалось проверить объявление"}


@pytest.mark.parametrize(
    "params",
    [
        {},
        {"item_id": ""},
        {"item_id": "abc"},
        {"item_id": "1.0"},
        {"item_id": True},
        {"item_id": 0},
        {"item_id": -1},
        {"item_id": 2**63},
    ],
)
def test_simple_predict_rejects_invalid_item_id(params):
    response = TestClient(app).post("/simple_predict", params=params)

    assert response.status_code == 400
    (error,) = response.json()["detail"]
    assert error["loc"] == ["query", "item_id"]


@pytest.mark.anyio
async def test_repositories_create_users_and_items(pool, stored_ad):
    seller, item = stored_ad
    async with pool.acquire() as connection:
        stored_seller = await connection.fetchrow(
            "SELECT * FROM users WHERE id = $1", seller["id"]
        )
        stored_item = await connection.fetchrow(
            "SELECT * FROM items WHERE id = $1", item["id"]
        )

    assert dict(stored_seller) == seller
    assert dict(stored_item) == item
