import asyncio
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from httpx import ASGITransport, AsyncClient

from jobs.moderation_worker import process_message
from jobs.outbox_relay import publish_batch
from main import app
from observability.tracing import JsonFormatter, trace_id

pytestmark = pytest.mark.anyio


async def test_request_id_generated_and_returned(client):
    first = await client.get("/")
    second = await client.get("/unknown")
    assert first.headers["X-Request-ID"]
    assert first.headers["X-Request-ID"] != second.headers["X-Request-ID"]
    assert trace_id.get() == "-"


async def test_parallel_requests_keep_separate_contexts(client, monkeypatch):
    async def lookup(task_id):
        await asyncio.sleep(0)
        assert trace_id.get() == f"request-{task_id}"

    monkeypatch.setattr("main.app.state.predictions.get_result", lookup)
    responses = await asyncio.gather(*(
        client.get(f"/moderation_result/{i}", headers={"X-Request-ID": f"request-{i}"})
        for i in range(1, 6)
    ))
    for i, response in enumerate(responses, 1):
        assert response.headers["X-Request-ID"] == f"request-{i}"
        assert response.status_code == 404
    assert trace_id.get() == "-"
    assert "request-1" not in (await client.get("/metrics")).text


async def test_unhandled_error_returns_trace_id(pool, monkeypatch):
    monkeypatch.setattr(app.state.predictions, "get_result", AsyncMock(side_effect=RuntimeError))
    transport = ASGITransport(app=app, raise_app_exceptions=False)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.get("/moderation_result/1", headers={"X-Request-ID": "failed"})
    assert response.status_code == 500
    assert response.headers["X-Request-ID"] == "failed"
    assert trace_id.get() == "-"


def test_logs_are_single_line_json():
    record = logging.LogRecord("api", logging.INFO, "", 1, "first\nsecond", (), None)
    line = JsonFormatter("api").format(record)
    assert len(line.splitlines()) == 1
    assert json.loads(line)["trace_id"] == "-"


@pytest.mark.integration
@pytest.mark.parametrize("supplied", [None, "course-test-42"])
async def test_trace_propagates_through_outbox_and_kafka(
    client, pool, cache, stored_ad, item_id, supplied, caplog, monkeypatch
):
    caplog.set_level(logging.INFO)
    monkeypatch.setattr(caplog.handler, "formatter", JsonFormatter("test"))
    headers = {"X-Request-ID": supplied} if supplied else {}
    response = await client.post("/async_predict", json={"item_id": item_id}, headers=headers)
    assert response.status_code == 202
    current = response.headers["X-Request-ID"]
    assert current and (supplied is None or supplied == current)
    assert await pool.fetchval("SELECT trace_id FROM outbox WHERE key = $1", str(item_id)) == current

    producer = Mock(send_and_wait=AsyncMock())
    assert await publish_batch(pool, producer) == 1
    (topic,), event = producer.send_and_wait.await_args
    assert event["headers"] == [("trace_id", current.encode())]
    assert trace_id.get() == "-"

    message = SimpleNamespace(topic=topic, partition=0, offset=0, **event)
    await process_message(pool, cache, producer, message)
    assert trace_id.get() == "-"
    result = await client.get(f"/moderation_result/{response.json()['task_id']}")
    assert result.json()["status"] == "completed"
    assert current not in (await client.get("/metrics")).text
    rows = [json.loads(line) for line in caplog.text.splitlines()]
    messages = [row["message"] for row in rows if row["trace_id"] == current]
    assert any("outbox" in msg for msg in messages)
    assert any("отправлено" in msg for msg in messages)
    assert any("завершена" in msg for msg in messages)
