import json
from unittest.mock import AsyncMock

import pytest
from fastapi.testclient import TestClient

from main import app
from repositories.predictions import PredictionsRepository


@pytest.mark.integration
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


@pytest.mark.integration
@pytest.mark.anyio
async def test_simple_predict_returns_404_for_missing_item(client, item_id):
    response = await client.post("/simple_predict", params={"item_id": item_id})

    assert response.status_code == 404
    assert response.json() == {"detail": "Объявление не найдено"}


def test_simple_predict_returns_500_when_lookup_fails(monkeypatch):
    repo = AsyncMock(spec=PredictionsRepository)
    repo.get_or_predict.side_effect = RuntimeError
    monkeypatch.setattr(app.state, "predictions", repo, raising=False)

    response = TestClient(app).post("/simple_predict", params={"item_id": 1})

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
@pytest.mark.parametrize("endpoint", ["/simple_predict", "/close"])
def test_rejects_invalid_item_id(params, endpoint):
    response = TestClient(app).post(endpoint, params=params)

    assert response.status_code == 400
    (error,) = response.json()["detail"]
    assert error["loc"] == ["query", "item_id"]


@pytest.mark.integration
@pytest.mark.anyio
async def test_repositories_create_users_and_items(pool, stored_ad):
    seller, item = stored_ad
    async with pool.acquire() as connection:
        stored_seller = await connection.fetchrow(
            "SELECT * FROM users WHERE id = $1", seller["id"]
        )
        stored_item = await connection.fetchrow(
            "SELECT * FROM advertisements WHERE id = $1", item["id"]
        )

    assert dict(stored_seller) == seller
    assert dict(stored_item) == item


@pytest.mark.integration
@pytest.mark.anyio
async def test_simple_predict_appends_audit_record(client, item_id, stored_ad, audit_log):
    response = await client.post("/simple_predict", params={"item_id": item_id})

    assert response.status_code == 200
    (line,) = audit_log.read_text().splitlines()
    entry = json.loads(line)
    assert entry.pop("timestamp")
    assert entry.pop("trace_id") == response.headers["X-Request-ID"]
    assert entry == {"item_id": item_id, "is_violation": True, "endpoint": "/simple_predict"}


@pytest.mark.integration
@pytest.mark.anyio
async def test_audit_error_does_not_change_prediction(client, item_id, stored_ad, audit_log):
    audit_log.mkdir()

    response = await client.post("/simple_predict", params={"item_id": item_id})

    assert response.status_code == 200
    assert response.json() is True
