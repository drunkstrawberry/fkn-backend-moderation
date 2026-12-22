import asyncio

from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError

from settings import REDIS_URL


def redis_client() -> Redis:
    return Redis.from_url(
        REDIS_URL,
        decode_responses=True,
        socket_connect_timeout=0.15,
        socket_timeout=0.15,
        retry=Retry(NoBackoff(), 0),
    )


async def is_ready(redis: Redis) -> bool:
    try:
        async with asyncio.timeout(0.25):
            await redis.ping()
    except (RedisError, OSError):
        return False
    return True
