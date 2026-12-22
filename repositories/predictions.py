from collections.abc import Awaitable, Callable

from asyncpg import Pool

from clients.postgres import acquire
from repositories.items import ItemsRepository
from schemas import ModerationResult
from storage.predictions import PredictionCache


class PredictionsRepository:
    def __init__(self, pool: Pool, cache: PredictionCache) -> None:
        self.pool = pool
        self.cache = cache

    async def get_result(self, task_id: int) -> ModerationResult | None:
        cached = await self.cache.get_task(task_id)
        if cached is not None:
            return cached

        # Держим блокировку до записи в Redis, чтобы после UPDATE или DELETE
        # параллельный запрос не успел вернуть старое значение в кэш.
        async with acquire(self.pool) as connection, connection.transaction():
            row = await connection.fetchrow(
                """
                SELECT id AS task_id, status, is_violation, error_message
                FROM moderation_results
                WHERE id = $1
                FOR SHARE
                """,
                task_id,
            )
            if row is None:
                return None
            result = ModerationResult(**row)
            await self.cache.set_task(result)
            return result

    async def get_or_predict(
        self, item_id: int, predict: Callable[[bool, int], Awaitable[bool]]
    ) -> bool | None:
        cached = await self.cache.get_item(item_id)
        if cached is not None:
            return cached

        async with acquire(self.pool) as connection:
            data = await ItemsRepository(connection).get_prediction_data(item_id)
        if data is None:
            return None

        result = await predict(data["is_verified"], data["images_qty"])

        # За время расчёта объявление могли закрыть. Синхронизируем только
        # короткую запись результата с /close, не удерживая соединение на модели.
        async with acquire(self.pool) as connection, connection.transaction():
            active = await connection.fetchval(
                "SELECT true FROM advertisements WHERE id = $1 AND NOT is_closed FOR SHARE", item_id
            )
            if not active:
                return None
            await self.cache.set_item(item_id, result)
        return result

    async def close(self, item_id: int) -> bool:
        async with acquire(self.pool) as connection, connection.transaction():
            closed = await connection.fetchval(
                "UPDATE advertisements SET is_closed = true WHERE id = $1 RETURNING id", item_id
            )
            if closed is None:
                return False
            tasks = await connection.fetch(
                "DELETE FROM moderation_results WHERE item_id = $1 RETURNING id", item_id
            )
            await self.cache.delete_item(item_id, [task["id"] for task in tasks])
            return True
