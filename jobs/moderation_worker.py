import asyncio
import base64
import json
import logging
import random
from asyncio import Lock
from datetime import UTC, datetime
from uuid import UUID
from weakref import WeakValueDictionary

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, ConsumerRecord, TopicPartition
from aiokafka.errors import KafkaError
from pydantic import AwareDatetime, BaseModel
from prometheus_client import start_http_server

from jobs.common import (
    RECONNECT_INTERVAL,
    TEMPORARY_DB_ERRORS,
    kafka_bootstrap_servers,
    kafka_producer,
    publish,
)
from observability.metrics import DLQ, MESSAGES, RETRIES, TASK_E2E
from observability.tracing import configure_logging, trace_context
from repositories.database import acquire
from repositories.items import ItemsRepository
from repositories.tasks import ModerationTasksRepository
from schemas import MAX_ID, PositiveId
from services.moderation import ModelError, moderation
from settings import MODERATION_DLQ_TOPIC, MODERATION_TOPIC, database_url
from storage.predictions import PredictionCache, redis_client

MAX_ATTEMPTS = 3
BACKOFF_BASE = 0.5
BACKOFF_CAP = 10.0
BACKOFF_JITTER = 0.25
logger = logging.getLogger(__name__)


class TemporaryModerationError(Exception):
    pass


class PermanentModerationError(Exception):
    pass


class ModerationEvent(BaseModel):
    event_id: UUID
    task_id: PositiveId
    item_id: PositiveId
    created_at: AwareDatetime


def backoff_delay(attempt: int) -> float:
    return min(BACKOFF_BASE * 2**attempt, BACKOFF_CAP) + random.uniform(0, BACKOFF_JITTER)


# Внутри процесса одновременные повторы ждут один расчёт. Между процессами
# уникальный event_id в БД защищает запись результата и дедупликацию.
_event_locks: WeakValueDictionary[UUID, Lock] = WeakValueDictionary()


async def handle_event(
    pool: asyncpg.Pool, cache: PredictionCache, event: ModerationEvent
) -> None:
    try:
        async with _event_locks.setdefault(event.event_id, Lock()):
            async with acquire(pool) as connection:
                tasks = ModerationTasksRepository(connection, cache)
                if await tasks.is_processed(event.event_id):
                    MESSAGES.labels("duplicate").inc()
                    return
                items = ItemsRepository(connection)
                data = await items.get_prediction_data(event.item_id)
                if data is None:
                    if await items.is_closed(event.item_id):
                        await tasks.claim_event(event.event_id)
                        return
                    raise PermanentModerationError("Объявление не найдено")
                if not await tasks.is_pending(event.task_id, event.item_id):
                    raise PermanentModerationError("Нет ожидающей задачи для этого объявления")

            is_violation = await moderation.has_violation(data["is_verified"], data["images_qty"])

            async with acquire(pool) as connection, connection.transaction():
                tasks = ModerationTasksRepository(connection, cache)
                if not await tasks.claim_event(event.event_id):
                    MESSAGES.labels("duplicate").inc()
                    return
                saved = await tasks.complete(event.task_id, is_violation)
            if saved:
                logger.info("Задача %s завершена, событие %s", event.task_id, event.event_id)
                MESSAGES.labels("completed").inc()
                TASK_E2E.observe((datetime.now(UTC) - event.created_at).total_seconds())
    except (ModelError, *TEMPORARY_DB_ERRORS) as error:
        raise TemporaryModerationError(str(error)) from error


async def handle_with_retry(
    pool: asyncpg.Pool, cache: PredictionCache, event: ModerationEvent
) -> tuple[Exception | None, int]:
    for attempt in range(MAX_ATTEMPTS):
        try:
            await handle_event(pool, cache, event)
            return None, attempt + 1
        except TemporaryModerationError as error:
            if attempt + 1 == MAX_ATTEMPTS:
                return error, MAX_ATTEMPTS
            logger.warning("Задача %s, попытка %s: %s", event.task_id, attempt + 1, error)
            await asyncio.sleep(backoff_delay(attempt))
            RETRIES.inc()
        except Exception as error:
            return error, attempt + 1


def payload_id(payload: object, field: str) -> int | None:
    if isinstance(payload, dict):
        value = payload.get(field)
        if type(value) is int and 0 < value <= MAX_ID:
            return value
    return None


async def send_to_dlq(
    producer: AIOKafkaProducer,
    message: ConsumerRecord,
    error: Exception,
    attempts: int,
) -> None:
    original = None
    if message.value is not None:
        try:
            original = message.value.decode("utf-8")
        except UnicodeDecodeError:
            original = {"base64": base64.b64encode(message.value).decode("ascii")}
    entry = {
        "original": original,
        "error_type": type(error).__name__,
        "error": str(error),
        "attempts": attempts,
        "failed_at": datetime.now(UTC).isoformat(),
        "source": {"topic": message.topic, "partition": message.partition, "offset": message.offset},
    }
    await publish(
        producer, MODERATION_DLQ_TOPIC, key=message.key,
        value=json.dumps(entry, ensure_ascii=False).encode("utf-8"),
    )
    DLQ.inc()


async def process_message(
    pool: asyncpg.Pool,
    cache: PredictionCache,
    producer: AIOKafkaProducer,
    message: ConsumerRecord,
) -> None:
    headers = dict(message.headers or [])
    raw_id = headers.get("trace_id") or b""
    with trace_context(raw_id.decode("ascii", errors="replace")):
        await process_in_context(pool, cache, producer, message)


async def process_in_context(
    pool: asyncpg.Pool,
    cache: PredictionCache,
    producer: AIOKafkaProducer,
    message: ConsumerRecord,
) -> None:
    event = None
    payload = None
    try:
        payload = json.loads(message.value)
        event = ModerationEvent.model_validate(payload)
    except (TypeError, ValueError) as invalid:
        error, attempts = PermanentModerationError(f"Некорректное событие: {invalid}"), 1
    else:
        error, attempts = await handle_with_retry(pool, cache, event)
        if error is None:
            return

    task_id = payload_id(payload, "task_id")
    if task_id is None:
        await send_to_dlq(producer, message, error, attempts)
        MESSAGES.labels("failed").inc()
        return

    while True:
        try:
            async with acquire(pool) as connection, connection.transaction():
                tasks = ModerationTasksRepository(connection, cache)
                if event is not None and not await tasks.claim_event(event.event_id):
                    MESSAGES.labels("duplicate").inc()
                    return
                created_at = await tasks.fail(task_id, payload_id(payload, "item_id"), str(error))
                await send_to_dlq(producer, message, error, attempts)
            break
        except TEMPORARY_DB_ERRORS as db_error:
            logger.warning("Не удалось сохранить статус задачи %s: %s", task_id, db_error)
            await asyncio.sleep(RECONNECT_INTERVAL)
    MESSAGES.labels("failed").inc()
    if created_at is not None:
        TASK_E2E.observe((datetime.now(UTC) - created_at).total_seconds())
    logger.error("Задача %s отправлена в DLQ после %s попыток: %s", task_id, attempts, error)


async def consume(
    pool: asyncpg.Pool,
    cache: PredictionCache,
    producer: AIOKafkaProducer,
    consumer: AIOKafkaConsumer,
) -> None:
    async for message in consumer:
        await process_message(pool, cache, producer, message)
        partition = TopicPartition(message.topic, message.partition)
        await consumer.commit({partition: message.offset + 1})


async def main() -> None:
    start_http_server(8001)
    async with (
        asyncpg.create_pool(database_url(), min_size=0, timeout=5, command_timeout=15) as pool,
        redis_client() as redis,
    ):
        cache = PredictionCache(redis)
        while True:
            try:
                async with kafka_producer() as producer:
                    consumer = AIOKafkaConsumer(
                        MODERATION_TOPIC,
                        bootstrap_servers=kafka_bootstrap_servers(),
                        group_id="moderation-worker",
                        enable_auto_commit=False,
                        auto_offset_reset="earliest",
                    )
                    try:
                        await consumer.start()
                        logger.info("Воркер запущен")
                        await consume(pool, cache, producer, consumer)
                    finally:
                        await consumer.stop()
            except (KafkaError, *TEMPORARY_DB_ERRORS) as error:
                logger.warning("Ошибка воркера: %s. Повтор через %s с", error, RECONNECT_INTERVAL)
                await asyncio.sleep(RECONNECT_INTERVAL)


if __name__ == "__main__":
    configure_logging("worker")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
