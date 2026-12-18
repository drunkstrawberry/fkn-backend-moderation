import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from os import getenv

import asyncpg
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaTimeoutError

from observability.tracing import trace_id
from repositories.database import DatabaseUnavailable

RECONNECT_INTERVAL = 5
TEMPORARY_DB_ERRORS = (
    DatabaseUnavailable,
    OSError,
    asyncpg.PostgresConnectionError,
    asyncpg.CannotConnectNowError,
    asyncpg.TooManyConnectionsError,
    asyncpg.TransactionRollbackError,
)


def kafka_bootstrap_servers() -> str:
    return getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


@asynccontextmanager
async def kafka_producer() -> AsyncIterator[AIOKafkaProducer]:
    producer = AIOKafkaProducer(
        bootstrap_servers=kafka_bootstrap_servers(),
        acks="all",
        request_timeout_ms=5_000,
    )
    try:
        await producer.start()
        yield producer
    finally:
        await producer.stop()


async def publish(
    producer: AIOKafkaProducer, topic: str, *, key: bytes | None, value: bytes
) -> None:
    try:
        headers = [("trace_id", trace_id.get().encode("ascii"))]
        await asyncio.wait_for(
            producer.send_and_wait(topic, key=key, value=value, headers=headers), timeout=10
        )
    except TimeoutError as error:
        raise KafkaTimeoutError(f"Нет подтверждения публикации в {topic}") from error
