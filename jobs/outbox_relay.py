import asyncio
import logging

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from prometheus_client import start_http_server

from clients.kafka import kafka_producer, publish
from clients.postgres import TEMPORARY_DB_ERRORS, acquire, create_pool
from observability.metrics import OLDEST_AGE, UNPUBLISHED
from observability.tracing import configure_logging, trace_context
from repositories.outbox import OutboxRepository
from settings import RECONNECT_INTERVAL, RELAY_METRICS_PORT

BATCH_SIZE = 100
POLL_INTERVAL = 1

logger = logging.getLogger(__name__)


async def publish_batch(pool: asyncpg.Pool, producer: AIOKafkaProducer) -> int:
    async with acquire(pool) as connection, connection.transaction():
        outbox = OutboxRepository(connection)
        events = await outbox.lock_unpublished(BATCH_SIZE)
        for event in events:
            with trace_context(event["trace_id"] or str(event["event_id"])):
                await publish(
                    producer,
                    event["topic"],
                    key=event["key"].encode("utf-8"),
                    value=event["payload"].encode("utf-8"),
                )
                await outbox.mark_published(event["event_id"])
                logger.info("Событие %s отправлено в %s", event["event_id"], event["topic"])
    return len(events)


async def update_outbox_metrics(pool: asyncpg.Pool) -> None:
    async with acquire(pool) as connection:
        count, age = await OutboxRepository(connection).backlog()
    UNPUBLISHED.set(count)
    OLDEST_AGE.set(age)


async def observe_outbox(pool: asyncpg.Pool) -> None:
    # Не зависим от подключения producer, иначе при сбое Kafka пропадёт рост очереди.
    while True:
        try:
            await update_outbox_metrics(pool)
        except TEMPORARY_DB_ERRORS:
            logger.warning("Не удалось прочитать outbox", exc_info=True)
        await asyncio.sleep(2)


async def main() -> None:
    start_http_server(RELAY_METRICS_PORT)
    async with (
        create_pool() as pool,
        asyncio.TaskGroup() as group,
    ):
        group.create_task(observe_outbox(pool))
        while True:
            try:
                async with kafka_producer() as producer:
                    logger.info("Outbox relay запущен")
                    while True:
                        if not await publish_batch(pool, producer):
                            await asyncio.sleep(POLL_INTERVAL)
            except (KafkaError, *TEMPORARY_DB_ERRORS) as error:
                logger.warning("Ошибка relay: %s. Повтор через %s с", error, RECONNECT_INTERVAL)
                await asyncio.sleep(RECONNECT_INTERVAL)


if __name__ == "__main__":
    configure_logging("relay")
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
