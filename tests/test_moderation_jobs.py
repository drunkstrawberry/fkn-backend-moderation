import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from aiokafka import TopicPartition
from aiokafka.errors import KafkaConnectionError

from jobs import moderation_worker as worker
from jobs.outbox_relay import publish_batch
from settings import MODERATION_DLQ_TOPIC, MODERATION_TOPIC

pytestmark = pytest.mark.anyio


@pytest.fixture
async def queued_event(task, pool, item_id):
    row = await pool.fetchrow("SELECT event_id, payload FROM outbox WHERE key = $1", str(item_id))
    return SimpleNamespace(
        topic=MODERATION_TOPIC, partition=1, offset=7, key=str(item_id).encode(),
        value=row["payload"].encode(), event_id=row["event_id"], task_id=task["task_id"],
    )


@pytest.fixture
def producer():
    return Mock(send_and_wait=AsyncMock())


@pytest.fixture
def retry_sleep(monkeypatch):
    sleep = AsyncMock()
    monkeypatch.setattr(worker, "asyncio", SimpleNamespace(sleep=sleep))
    return sleep


async def test_relay_publishes_only_unpublished(pool, producer, client, queued_event, item_id):
    already_published = await client.post("/async_predict", json={"item_id": item_id})
    await pool.execute(
        "UPDATE outbox SET published_at = now() WHERE payload->>'task_id' = $1",
        str(already_published.json()["task_id"]),
    )

    assert await publish_batch(pool, producer) == 1
    assert await publish_batch(pool, producer) == 0
    producer.send_and_wait.assert_awaited_once_with(
        MODERATION_TOPIC, key=queued_event.key, value=queued_event.value,
    )
    assert await pool.fetchval(
        "SELECT published_at FROM outbox WHERE event_id = $1", queued_event.event_id
    ) is not None


async def test_relay_keeps_unsent_event_when_kafka_fails(pool, producer, queued_event):
    producer.send_and_wait.side_effect = KafkaConnectionError()

    with pytest.raises(KafkaConnectionError):
        await publish_batch(pool, producer)

    assert await pool.fetchval(
        "SELECT published_at FROM outbox WHERE event_id = $1", queued_event.event_id
    ) is None


async def test_worker_deduplicates_concurrent_delivery(pool, producer, queued_event, monkeypatch):
    predict = Mock(wraps=worker.moderation.has_violation)
    monkeypatch.setattr(worker.moderation, "has_violation", predict)

    await asyncio.gather(
        worker.process_message(pool, producer, queued_event),
        worker.process_message(pool, producer, queued_event),
    )

    predict.assert_called_once_with(False, 0)
    producer.send_and_wait.assert_not_awaited()
    assert await pool.fetchval(
        "SELECT is_violation FROM moderation_results WHERE id = $1", queued_event.task_id
    ) is True


async def test_worker_retries_temporary_error(
    pool, producer, queued_event, retry_sleep, monkeypatch
):
    predict = Mock(side_effect=[TimeoutError(), TimeoutError(), False])
    monkeypatch.setattr(worker.moderation, "has_violation", predict)

    await worker.process_message(pool, producer, queued_event)

    assert predict.call_count == 3
    assert retry_sleep.await_count == 2
    producer.send_and_wait.assert_not_awaited()
    status, decision = await pool.fetchrow(
        "SELECT status, is_violation FROM moderation_results WHERE id = $1", queued_event.task_id
    )
    assert (status, decision) == ("completed", False)


@pytest.mark.parametrize(
    ("error_type", "attempts"),
    [("PermanentModerationError", 1), ("TemporaryModerationError", 3)],
)
async def test_worker_sends_failed_job_to_dlq(
    pool, producer, queued_event, retry_sleep, monkeypatch, item_id, error_type, attempts
):
    if attempts == 1:
        await pool.execute("DELETE FROM items WHERE id = $1", item_id)
    else:
        monkeypatch.setattr(
            worker.moderation, "has_violation", Mock(side_effect=TimeoutError("Модель недоступна")),
        )

    await worker.process_message(pool, producer, queued_event)
    await worker.process_message(pool, producer, queued_event)

    producer.send_and_wait.assert_awaited_once()
    (topic,), kwargs = producer.send_and_wait.await_args
    entry = json.loads(kwargs["value"])
    assert topic == MODERATION_DLQ_TOPIC
    assert kwargs["key"] == queued_event.key
    assert entry["original"] == queued_event.value.decode()
    assert entry["error_type"] == error_type
    assert entry["attempts"] == attempts
    assert entry["source"] == {"topic": MODERATION_TOPIC, "partition": 1, "offset": 7}
    assert entry["failed_at"]
    assert retry_sleep.await_count == attempts - 1
    result = await pool.fetchrow(
        "SELECT status, error_message, processed_at FROM moderation_results WHERE id = $1",
        queued_event.task_id,
    )
    assert result["status"] == "failed"
    assert result["error_message"] == entry["error"]
    assert result["processed_at"] is not None


@pytest.mark.parametrize("can_publish", [True, False])
async def test_worker_commits_only_after_dlq(
    pool, producer, queued_event, item_id, can_publish
):
    await pool.execute("DELETE FROM items WHERE id = $1", item_id)
    consumer = MagicMock(commit=AsyncMock())
    consumer.__aiter__.return_value = [queued_event]

    if can_publish:
        async def verify_processed(_offsets):
            producer.send_and_wait.assert_awaited_once()
            assert await pool.fetchval(
                "SELECT status FROM moderation_results WHERE id = $1", queued_event.task_id
            ) == "failed"

        consumer.commit.side_effect = verify_processed
        await worker.consume(pool, producer, consumer)
        consumer.commit.assert_awaited_once_with({TopicPartition(MODERATION_TOPIC, 1): 8})
    else:
        producer.send_and_wait.side_effect = KafkaConnectionError()
        with pytest.raises(KafkaConnectionError):
            await worker.consume(pool, producer, consumer)
        consumer.commit.assert_not_awaited()
        assert await pool.fetchval(
            "SELECT status FROM moderation_results WHERE id = $1", queued_event.task_id
        ) == "pending"


async def test_worker_dlqs_invalid_payload(pool, producer, queued_event):
    queued_event.value = json.dumps({"task_id": queued_event.task_id, "item_id": True}).encode()

    await worker.process_message(pool, producer, queued_event)

    entry = json.loads(producer.send_and_wait.await_args.kwargs["value"])
    assert entry["error_type"] == "PermanentModerationError"
    assert entry["attempts"] == 1
    assert await pool.fetchval(
        "SELECT status FROM moderation_results WHERE id = $1", queued_event.task_id
    ) == "failed"


@pytest.mark.parametrize("attempt, exponential", [(0, 0.5), (1, 1.0), (2, 2.0), (5, 10.0), (6, 10.0)])
@pytest.mark.parametrize("jitter", [0.0, worker.BACKOFF_JITTER])
def test_backoff_delay_can_grow_to_cap_plus_jitter(monkeypatch, attempt, exponential, jitter):
    uniform = Mock(return_value=jitter)
    monkeypatch.setattr(worker.random, "uniform", uniform)

    assert worker.backoff_delay(attempt) == exponential + jitter
    uniform.assert_called_once_with(0, worker.BACKOFF_JITTER)
