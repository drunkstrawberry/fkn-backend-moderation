import asyncio
import logging

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

from jobs.common import RECONNECT_INTERVAL, TEMPORARY_DB_ERRORS, kafka_producer, publish
from repositories.outbox import OutboxRepository
from settings import database_url

BATCH_SIZE = 100
POLL_INTERVAL = 1

logger = logging.getLogger(__name__)


async def publish_batch(pool: asyncpg.Pool, producer: AIOKafkaProducer) -> int:
    async with pool.acquire() as connection, connection.transaction():
        outbox = OutboxRepository(connection)
        events = await outbox.lock_unpublished(BATCH_SIZE)
        for event in events:
            await publish(
                producer,
                event["topic"],
                key=event["key"].encode("utf-8"),
                value=event["payload"].encode("utf-8"),
            )
            await outbox.mark_published(event["event_id"])
    return len(events)


async def main() -> None:
    async with asyncpg.create_pool(database_url(), min_size=0, timeout=5) as pool:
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
    logging.basicConfig(level=logging.INFO)
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
