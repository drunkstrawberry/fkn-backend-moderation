import json
from datetime import datetime
from unittest.mock import patch
from uuid import uuid4

import asyncpg
import pytest
from fastapi.testclient import TestClient

from main import app
from repositories.outbox import OutboxRepository
from settings import MODERATION_TOPIC


@pytest.mark.integration
@pytest.mark.anyio
async def test_async_predict_saves_pending_task_and_event(task, pool, item_id):
    assert task == {"task_id": task["task_id"], "status": "pending"}
    async with pool.acquire() as connection:
        result = await connection.fetchrow(
            "SELECT * FROM moderation_results WHERE id = $1", task["task_id"]
        )
        events = await connection.fetch("SELECT * FROM outbox WHERE key = $1", str(item_id))

    assert result["item_id"] == item_id
    assert result["status"] == "pending"
    assert result["is_violation"] is None
    assert result["error_message"] is None
    assert result["processed_at"] is None
    (event,) = events
    assert event["topic"] == MODERATION_TOPIC
    assert event["published_at"] is None
    payload = json.loads(event["payload"])
    assert datetime.fromisoformat(payload.pop("created_at")) == result["created_at"]
    assert payload == {
        "event_id": str(event["event_id"]),
        "task_id": task["task_id"],
        "item_id": item_id,
    }


@pytest.mark.integration
@pytest.mark.anyio
async def test_async_predict_returns_404_for_missing_ad(client, item_id):
    response = await client.post("/async_predict", json={"item_id": item_id})
    assert response.status_code == 404


@pytest.mark.parametrize("body", [{}, *({"item_id": x} for x in ("1", True, 1.0, 0, -1, 2**63))])
def test_async_predict_validates_item_id(body):
    response = TestClient(app).post("/async_predict", json=body)
    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["body", "item_id"]


@pytest.mark.integration
@pytest.mark.anyio
@pytest.mark.parametrize(
    ("status", "is_violation", "error"),
    [("pending", None, None), ("completed", False, None), ("failed", None, "Ошибка")],
)
async def test_moderation_result_returns_stored_status(
    client, pool, task, status, is_violation, error
):
    task_id = task["task_id"]
    await pool.execute(
        """
        UPDATE moderation_results
        SET status = $2, is_violation = $3, error_message = $4
        WHERE id = $1
        """,
        task_id, status, is_violation, error,
    )

    response = await client.get(f"/moderation_result/{task_id}")

    assert response.status_code == 200
    assert response.json() == {
        "task_id": task_id, "status": status, "is_violation": is_violation, "error_message": error,
    }


@pytest.mark.integration
@pytest.mark.anyio
async def test_moderation_result_returns_404_for_missing_task(client, item_id):
    response = await client.get(f"/moderation_result/{item_id}")
    assert response.status_code == 404


@pytest.mark.parametrize("task_id", ["abc", "1.0", "0", "-1", str(2**63)])
def test_moderation_result_validates_task_id(task_id):
    response = TestClient(app).get(f"/moderation_result/{task_id}")
    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["path", "task_id"]


@pytest.mark.integration
@pytest.mark.anyio
async def test_outbox_insert_failure_rolls_back_task(client, pool, stored_ad, item_id):
    async def insert_invalid_event(self, *_):
        await self.connection.execute("INSERT INTO outbox (event_id) VALUES ($1)", uuid4())

    with patch.object(OutboxRepository, "create_moderation_event", insert_invalid_event):
        with pytest.raises(asyncpg.NotNullViolationError):
            await client.post("/async_predict", json={"item_id": item_id})

    assert not await pool.fetchval("SELECT 1 FROM moderation_results WHERE item_id = $1", item_id)
    assert not await pool.fetchval("SELECT 1 FROM outbox WHERE key = $1", str(item_id))
