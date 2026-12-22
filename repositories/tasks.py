from datetime import datetime
from uuid import UUID

from asyncpg import Connection, Record

from storage.predictions import PredictionCache


class ModerationTasksRepository:
    def __init__(self, connection: Connection, cache: PredictionCache) -> None:
        self.connection = connection
        self.cache = cache

    async def create(self, item_id: int) -> Record | None:
        return await self.connection.fetchrow(
            """
            INSERT INTO moderation_results (item_id)
            SELECT id FROM advertisements WHERE id = $1 AND NOT is_closed FOR SHARE
            RETURNING id AS task_id, status, created_at
            """,
            item_id,
        )

    async def is_processed(self, event_id: UUID) -> bool:
        return await self.connection.fetchval(
            "SELECT EXISTS(SELECT 1 FROM processed_events WHERE event_id = $1)", event_id
        )

    async def claim_event(self, event_id: UUID) -> bool:
        claimed = await self.connection.fetchval(
            """
            INSERT INTO processed_events (event_id) VALUES ($1)
            ON CONFLICT DO NOTHING
            RETURNING event_id
            """,
            event_id,
        )
        return claimed is not None

    async def is_pending(self, task_id: int, item_id: int) -> bool:
        pending = await self.connection.fetchval(
            """
            SELECT true FROM moderation_results
            WHERE id = $1 AND item_id = $2 AND status = 'pending'
            """,
            task_id,
            item_id,
        )
        return pending is not None

    async def complete(self, task_id: int, is_violation: bool) -> bool:
        # /close может удалить задачу за время работы модели.
        saved = await self.connection.fetchval(
            """
            UPDATE moderation_results
            SET status = 'completed', is_violation = $2, processed_at = now()
            WHERE id = $1 AND status = 'pending'
            RETURNING true
            """,
            task_id,
            is_violation,
        )
        if saved:
            await self.cache.delete_task(task_id)
        return bool(saved)

    async def fail(self, task_id: int, item_id: int | None, error: str) -> datetime | None:
        created_at = await self.connection.fetchval(
            """
            UPDATE moderation_results
            SET status = 'failed', error_message = $3, processed_at = now()
            WHERE id = $1 AND status = 'pending'
                AND ($2::bigint IS NULL OR item_id = $2)
            RETURNING created_at
            """,
            task_id,
            item_id,
            error,
        )
        if created_at is not None:
            await self.cache.delete_task(task_id)
        return created_at
