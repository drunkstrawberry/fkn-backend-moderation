from datetime import datetime
from uuid import UUID, uuid4

from asyncpg import Connection, Record

from observability.tracing import trace_id
from settings import MODERATION_TOPIC


class OutboxRepository:
    def __init__(self, connection: Connection) -> None:
        self.connection = connection

    async def create_moderation_event(
        self, task_id: int, item_id: int, created_at: datetime
    ) -> None:
        await self.connection.execute(
            """
            INSERT INTO outbox (event_id, topic, key, payload, created_at, trace_id)
            VALUES (
                $1, $2, $3,
                jsonb_build_object(
                    'event_id', $1::uuid, 'task_id', $4::bigint,
                    'item_id', $5::bigint, 'created_at', $6::timestamptz
                ),
                $6, $7
            )
            """,
            uuid4(),
            MODERATION_TOPIC,
            str(item_id),
            task_id,
            item_id,
            created_at,
            trace_id.get(),
        )

    async def lock_unpublished(self, limit: int) -> list[Record]:
        return await self.connection.fetch(
            """
            SELECT event_id, topic, key, payload, trace_id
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

    async def backlog(self) -> Record:
        return await self.connection.fetchrow("""
            SELECT count(*), coalesce(extract(epoch FROM now() - min(created_at)), 0)
            FROM outbox WHERE published_at IS NULL
        """)
