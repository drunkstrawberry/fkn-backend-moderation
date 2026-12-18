import asyncio
import logging
from collections.abc import Iterable
from os import getenv

from pydantic import ValidationError
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError

from observability.metrics import CACHE_REQUESTS
from schemas import ModerationResult

logger = logging.getLogger(__name__)

# Пяти минут хватает для повторных запросов после проверки объявления.
# Статус pending опрашивают часто, но уже через несколько секунд он может измениться.
# При смене статуса и закрытии удаляем ключи сразу, TTL ограничивает срок хранения.
RESULT_TTL = 300
PENDING_TTL = 5


def redis_client() -> Redis:
    return Redis.from_url(
        getenv("REDIS_URL", "redis://localhost:6379/0"),
        decode_responses=True,
        socket_connect_timeout=0.15,
        socket_timeout=0.15,
        retry=Retry(NoBackoff(), 0),
    )


def task_key(task_id: int) -> str:
    return f"moderation:task:{task_id}"


def item_key(item_id: int) -> str:
    return f"moderation:item:{item_id}"


class PredictionCache:
    def __init__(self, redis: Redis) -> None:
        self.redis = redis
        self._invalidated: set[str] = set()

    async def _get(self, key: str) -> str | None:
        if key in self._invalidated:
            # DEL мог не дойти до Redis при обрыве связи. Не отдаём старый
            # результат и повторяем удаление при первом обращении к ключу.
            await self._delete(key)
            CACHE_REQUESTS.labels("miss").inc()
            return None
        try:
            value = await self.redis.get(key)
            CACHE_REQUESTS.labels("miss" if value is None else "hit").inc()
            return value
        except RedisError:
            CACHE_REQUESTS.labels("error").inc()
            logger.warning("Не удалось прочитать %s из Redis", key, exc_info=True)
            return None

    async def _set(self, key: str, value: str, ttl: int) -> None:
        try:
            await self.redis.set(key, value, ex=ttl)
        except RedisError:
            CACHE_REQUESTS.labels("error").inc()
            logger.warning("Не удалось записать %s в Redis", key, exc_info=True)

    async def get_task(self, task_id: int) -> ModerationResult | None:
        value = await self._get(task_key(task_id))
        if value is None:
            return None
        try:
            return ModerationResult.model_validate_json(value)
        except ValidationError:
            logger.warning("Некорректный результат задачи %s в Redis", task_id)
            return None

    async def set_task(self, result: ModerationResult) -> None:
        ttl = PENDING_TTL if result.status == "pending" else RESULT_TTL
        await self._set(task_key(result.task_id), result.model_dump_json(), ttl)

    async def get_item(self, item_id: int) -> bool | None:
        value = await self._get(item_key(item_id))
        if value not in ("0", "1"):
            return None
        return value == "1"

    async def set_item(self, item_id: int, is_violation: bool) -> None:
        await self._set(item_key(item_id), "1" if is_violation else "0", RESULT_TTL)

    async def _delete(self, *keys: str) -> None:
        try:
            await self.redis.delete(*keys)
            self._invalidated.difference_update(keys)
        except RedisError:
            fresh = set(keys) - self._invalidated
            if fresh:
                self._invalidated.update(fresh)
                asyncio.get_running_loop().call_later(
                    RESULT_TTL, self._invalidated.difference_update, fresh
                )
            CACHE_REQUESTS.labels("error").inc()
            logger.warning("Не удалось удалить ключи из Redis", exc_info=True)

    async def delete_task(self, task_id: int) -> None:
        await self._delete(task_key(task_id))

    async def delete_item(self, item_id: int, task_ids: Iterable[int]) -> None:
        await self._delete(item_key(item_id), *(task_key(t) for t in task_ids))
