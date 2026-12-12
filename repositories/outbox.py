from datetime import datetime
from uuid import UUID, uuid4

from asyncpg import Connection, Record

from settings import MODERATION_TOPIC


class OutboxRepository:
    def __init__(self, connection: Connection) -> None:
        self.connection = connection

    async def create_moderation_event(
        self, task_id: int, item_id: int, created_at: datetime
    ) -> None:
        await self.connection.execute(
            """
            INSERT INTO outbox (event_id, topic, key, payload, created_at)
            VALUES (
                $1, $2, $3,
                jsonb_build_object(
                    'event_id', $1::uuid, 'task_id', $4::bigint,
                    'item_id', $5::bigint, 'created_at', $6::timestamptz
                ),
                $6
            )
            """,
            uuid4(),
            MODERATION_TOPIC,
            str(item_id),
            task_id,
            item_id,
            created_at,
        )

    async def lock_unpublished(self, limit: int) -> list[Record]:
        return await self.connection.fetch(
            """
            SELECT event_id, topic, key, payload
            FROM outbox
            WHERE published_at IS NULL
            ORDER BY created_at, event_id
            LIMIT $1
            FOR UPDATE SKIP LOCKED
            """,
            limit,
        )

    async def mark_published(self, event_id: UUID) -> None:
        await self.connection.execute(
            "UPDATE outbox SET published_at = now() WHERE event_id = $1", event_id
        )
