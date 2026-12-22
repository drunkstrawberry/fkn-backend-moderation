import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaTimeoutError

from observability.tracing import trace_id
from settings import KAFKA_BOOTSTRAP_SERVERS, KAFKA_GROUP_ID, MODERATION_TOPIC


@asynccontextmanager
async def kafka_consumer() -> AsyncIterator[AIOKafkaConsumer]:
    consumer = AIOKafkaConsumer(
        MODERATION_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_GROUP_ID,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    try:
        await consumer.start()
        yield consumer
    finally:
        await consumer.stop()


@asynccontextmanager
async def kafka_producer() -> AsyncIterator[AIOKafkaProducer]:
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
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
