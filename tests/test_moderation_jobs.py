import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import pytest
from aiokafka import TopicPartition
from aiokafka.errors import KafkaConnectionError
from prometheus_client import REGISTRY
from redis.exceptions import RedisError

from clients import kafka
from jobs import moderation_worker as worker
from jobs.outbox_relay import publish_batch, update_outbox_metrics
from settings import MODERATION_DLQ_TOPIC, MODERATION_TOPIC

pytestmark = pytest.mark.anyio


@pytest.fixture
async def queued_event(task, pool, item_id):
    row = await pool.fetchrow(
        "SELECT event_id, payload, trace_id FROM outbox WHERE key = $1", str(item_id)
    )
    return SimpleNamespace(
        topic=MODERATION_TOPIC, partition=1, offset=7, key=str(item_id).encode(),
        headers=[("trace_id", row["trace_id"].encode())],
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


@pytest.mark.integration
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
        headers=queued_event.headers,
    )
    assert await pool.fetchval(
        "SELECT published_at FROM outbox WHERE event_id = $1", queued_event.event_id
    ) is not None


@pytest.mark.integration
async def test_relay_keeps_unsent_event_when_kafka_fails(pool, producer, queued_event):
    producer.send_and_wait.side_effect = KafkaConnectionError()

    with pytest.raises(KafkaConnectionError):
        await publish_batch(pool, producer)

    assert await pool.fetchval(
        "SELECT published_at FROM outbox WHERE event_id = $1", queued_event.event_id
    ) is None


@pytest.mark.integration
async def test_worker_deduplicates_concurrent_delivery(pool, cache, producer, queued_event, monkeypatch):
    completed = REGISTRY.get_sample_value("moderation_messages_total", {"status": "completed"})
    duplicates = REGISTRY.get_sample_value("moderation_messages_total", {"status": "duplicate"})
    durations = REGISTRY.get_sample_value("moderation_task_e2e_seconds_count")
    predict = AsyncMock(wraps=worker.moderation.has_violation)
    monkeypatch.setattr(worker.moderation, "has_violation", predict)

    await asyncio.gather(
        worker.process_message(pool, cache, producer, queued_event),
        worker.process_message(pool, cache, producer, queued_event),
    )

    done = REGISTRY.get_sample_value("moderation_messages_total", {"status": "completed"})
    assert done - completed == 1
    repeated = REGISTRY.get_sample_value("moderation_messages_total", {"status": "duplicate"})
    assert repeated - duplicates == 1
    assert REGISTRY.get_sample_value("moderation_task_e2e_seconds_count") - durations == 1
    predict.assert_awaited_once_with(False, 0)
    producer.send_and_wait.assert_not_awaited()
    assert await pool.fetchval(
        "SELECT is_violation FROM moderation_results WHERE id = $1", queued_event.task_id
    ) is True


@pytest.mark.integration
async def test_worker_retries_temporary_error(
    pool, cache, producer, queued_event, retry_sleep, monkeypatch
):
    before = REGISTRY.get_sample_value("moderation_retries_total")
    predict = AsyncMock(side_effect=[TimeoutError(), TimeoutError(), False])
    monkeypatch.setattr(worker.moderation, "has_violation", predict)

    await worker.process_message(pool, cache, producer, queued_event)

    assert REGISTRY.get_sample_value("moderation_retries_total") - before == 2
    assert predict.await_count == 3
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
@pytest.mark.integration
async def test_worker_sends_failed_job_to_dlq(
    pool, cache, producer, queued_event, retry_sleep, monkeypatch, item_id, error_type, attempts
):
    dlq = REGISTRY.get_sample_value("moderation_dlq_total")
    retries = REGISTRY.get_sample_value("moderation_retries_total")
    if attempts == 1:
        await pool.execute("DELETE FROM advertisements WHERE id = $1", item_id)
    else:
        monkeypatch.setattr(
            worker.moderation, "has_violation", AsyncMock(side_effect=TimeoutError("Модель недоступна")),
        )

    await worker.process_message(pool, cache, producer, queued_event)
    await worker.process_message(pool, cache, producer, queued_event)

    producer.send_and_wait.assert_awaited_once()
    (topic,), kwargs = producer.send_and_wait.await_args
    entry = json.loads(kwargs["value"])
    assert topic == MODERATION_DLQ_TOPIC
    assert kwargs["headers"] == queued_event.headers
    assert kwargs["key"] == queued_event.key
    assert entry["original"] == queued_event.value.decode()
    assert entry["error_type"] == error_type
    assert entry["attempts"] == attempts
    assert entry["source"] == {"topic": MODERATION_TOPIC, "partition": 1, "offset": 7}
    assert entry["failed_at"]
    assert REGISTRY.get_sample_value("moderation_dlq_total") - dlq == 1
    assert REGISTRY.get_sample_value("moderation_retries_total") - retries == attempts - 1
    assert retry_sleep.await_count == attempts - 1
    result = await pool.fetchrow(
        "SELECT status, error_message, processed_at FROM moderation_results WHERE id = $1",
        queued_event.task_id,
    )
    assert result["status"] == "failed"
    assert result["error_message"] == entry["error"]
    assert result["processed_at"] is not None


@pytest.mark.parametrize("can_publish", [True, False])
@pytest.mark.integration
async def test_worker_commits_only_after_dlq(
    pool, cache, producer, queued_event, item_id, can_publish
):
    await pool.execute("DELETE FROM advertisements WHERE id = $1", item_id)
    stopping = asyncio.Event()
    partition = TopicPartition(MODERATION_TOPIC, 1)
    consumer = MagicMock(commit=AsyncMock(), getmany=AsyncMock(return_value={partition: [queued_event]}))

    if can_publish:
        async def verify_processed(_offsets):
            stopping.set()
            producer.send_and_wait.assert_awaited_once()
            assert await pool.fetchval(
                "SELECT status FROM moderation_results WHERE id = $1", queued_event.task_id
            ) == "failed"

        consumer.commit.side_effect = verify_processed
        await worker.consume(pool, cache, producer, consumer, stopping)
        consumer.commit.assert_awaited_once_with({TopicPartition(MODERATION_TOPIC, 1): 8})
    else:
        producer.send_and_wait.side_effect = KafkaConnectionError()
        with pytest.raises(KafkaConnectionError):
            await worker.consume(pool, cache, producer, consumer, stopping)
        consumer.commit.assert_not_awaited()
        assert await pool.fetchval(
            "SELECT status FROM moderation_results WHERE id = $1", queued_event.task_id
        ) == "pending"


@pytest.mark.integration
async def test_worker_dlqs_invalid_payload(pool, cache, producer, queued_event):
    queued_event.value = json.dumps({"task_id": queued_event.task_id, "item_id": True}).encode()

    await worker.process_message(pool, cache, producer, queued_event)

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


@pytest.mark.integration
@pytest.mark.parametrize("final_status", ["completed", "failed"])
async def test_worker_invalidates_cached_pending(
    client, pool, cache, producer, queued_event, final_status, monkeypatch
):
    path = f"/moderation_result/{queued_event.task_id}"
    assert (await client.get(path)).json()["status"] == "pending"
    assert (await cache.get_task(queued_event.task_id)).status == "pending"
    if final_status == "failed":
        monkeypatch.setattr(worker.moderation, "has_violation", AsyncMock(side_effect=ValueError))

    await worker.process_message(pool, cache, producer, queued_event)

    assert await cache.get_task(queued_event.task_id) is None
    assert (await client.get(path)).json()["status"] == final_status
    assert (await cache.get_task(queued_event.task_id)).status == final_status


@pytest.mark.integration
async def test_worker_skips_event_after_close(
    client, pool, cache, producer, queued_event, item_id, model_sleep
):
    response = await client.post("/close", params={"item_id": item_id})
    assert response.status_code == 204

    await worker.process_message(pool, cache, producer, queued_event)

    model_sleep.assert_not_awaited()
    producer.send_and_wait.assert_not_awaited()
    assert (await client.get(f"/moderation_result/{queued_event.task_id}")).status_code == 404


@pytest.mark.integration
async def test_pending_is_readable_while_model_runs(
    pool, cache, producer, client, queued_event, model_sleep
):
    started = asyncio.Event()
    release = asyncio.Event()

    async def wait_for_model(_delay):
        assert pool.get_idle_size() == pool.get_size()
        started.set()
        await release.wait()

    model_sleep.side_effect = wait_for_model
    path = f"/moderation_result/{queued_event.task_id}"
    async with asyncio.timeout(5), asyncio.TaskGroup() as group:
        group.create_task(worker.process_message(pool, cache, producer, queued_event))
        await started.wait()
        assert (await client.get(path)).json()["status"] == "pending"
        release.set()

    assert (await client.get(path)).json()["status"] == "completed"


@pytest.mark.integration
async def test_worker_commits_during_redis_outage(pool, cache, producer, queued_event):
    with patch.object(cache.redis, "delete", side_effect=RedisError):
        await worker.process_message(pool, cache, producer, queued_event)

    producer.send_and_wait.assert_not_awaited()
    query = "SELECT status FROM moderation_results WHERE id = $1"
    assert await pool.fetchval(query, queued_event.task_id) == "completed"


@pytest.mark.integration
async def test_relay_reports_backlog(pool, producer, queued_event):
    await update_outbox_metrics(pool)
    before = REGISTRY.get_sample_value("outbox_unpublished")
    assert REGISTRY.get_sample_value("outbox_oldest_unpublished_age_seconds") > 0
    await publish_batch(pool, producer)
    await update_outbox_metrics(pool)
    assert before - REGISTRY.get_sample_value("outbox_unpublished") == 1
    assert REGISTRY.get_sample_value("outbox_oldest_unpublished_age_seconds") == 0


async def test_stop_during_processing_finishes_one_message_and_commits(monkeypatch, producer):
    stopping = asyncio.Event()
    started = asyncio.Event()
    finish = asyncio.Event()
    partition = TopicPartition(MODERATION_TOPIC, 2)
    message = SimpleNamespace(offset=15)
    consumer = MagicMock(commit=AsyncMock(), getmany=AsyncMock(return_value={partition: [message]}))

    async def hold(*_):
        started.set()
        await finish.wait()

    monkeypatch.setattr(worker, "process_message", hold)
    async with asyncio.timeout(2), asyncio.TaskGroup() as group:
        group.create_task(worker.consume(MagicMock(), MagicMock(), producer, consumer, stopping))
        await started.wait()
        stopping.set()
        consumer.commit.assert_not_awaited()
        finish.set()
    consumer.commit.assert_awaited_once_with({partition: 16})
    consumer.getmany.assert_awaited_once_with(timeout_ms=500, max_records=1)


async def test_stop_during_poll_leaves_message_for_another_worker(monkeypatch, producer):
    stopping = asyncio.Event()

    async def poll(**kwargs):
        stopping.set()
        return {TopicPartition(MODERATION_TOPIC, 0): [SimpleNamespace(offset=4)]}

    consumer = MagicMock(getmany=AsyncMock(side_effect=poll), commit=AsyncMock())
    handle = AsyncMock()
    monkeypatch.setattr(worker, "process_message", handle)
    await worker.consume(MagicMock(), MagicMock(), producer, consumer, stopping)
    handle.assert_not_awaited()
    consumer.commit.assert_not_awaited()


async def test_retry_budget_and_dlq_without_database(monkeypatch, producer, retry_sleep):
    event = worker.ModerationEvent(
        event_id="bcc38cf2-ae22-4bed-bd21-081b4c29bd06", item_id=2, task_id=5,
        created_at="2026-01-01T10:00:00Z",
    )
    handler = AsyncMock(side_effect=worker.TemporaryModerationError("timeout"))
    monkeypatch.setattr(worker, "handle_event", handler)
    error, attempts = await worker.handle_with_retry(MagicMock(), MagicMock(), event)
    assert attempts == handler.await_count == 3
    assert retry_sleep.await_count == 2
    message = SimpleNamespace(
        topic=MODERATION_TOPIC, key=b"2", value=event.model_dump_json().encode(), partition=1, offset=7
    )
    await worker.send_to_dlq(producer, message, error, attempts)
    (topic,), kwargs = producer.send_and_wait.await_args
    assert topic == MODERATION_DLQ_TOPIC
    assert json.loads(kwargs["value"])["attempts"] == 3


@pytest.mark.parametrize("fail_start", [False, True])
async def test_consumer_group_uses_manual_commit_and_always_stops(fail_start):
    consumer = AsyncMock()
    if fail_start:
        consumer.start.side_effect = KafkaConnectionError()
    with patch.object(kafka, "AIOKafkaConsumer", return_value=consumer) as factory:
        if fail_start:
            with pytest.raises(KafkaConnectionError):
                async with kafka.kafka_consumer():
                    pytest.fail("Запуск consumer должен завершиться ошибкой")
        else:
            async with kafka.kafka_consumer() as started:
                assert started is consumer
                consumer.stop.assert_not_awaited()

    factory.assert_called_once_with(
        MODERATION_TOPIC,
        bootstrap_servers=kafka.KAFKA_BOOTSTRAP_SERVERS,
        group_id=kafka.KAFKA_GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    consumer.stop.assert_awaited_once()
