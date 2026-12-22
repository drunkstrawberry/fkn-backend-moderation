from datetime import timedelta

from asyncpg import Connection

# По одному ключу на задачу для всех хостов. PostgreSQL освобождает его и при
# откате транзакции, и при обрыве соединения с процессом очистки.
CLEANUP_LOCK = 781202601
MONITOR_LOCK = 781202602
OUTBOX_RETENTION = timedelta(days=7)
# Храним ключи дедупликации дольше стандартного окна повторной доставки.
PROCESSED_RETENTION = timedelta(days=30)
STUCK_AFTER = timedelta(minutes=10)


async def queue_state(connection: Connection) -> dict:
    async with connection.transaction():
        if not await connection.fetchval("SELECT pg_try_advisory_xact_lock($1)", MONITOR_LOCK):
            return {"skipped": True}
        row = await connection.fetchrow("""
            SELECT pending.*, unpublished.*, failed.*
            FROM (
                SELECT count(*) AS pending_count,
                       count(*) FILTER (WHERE created_at < now() - $1::interval) AS stuck_count,
                       extract(epoch FROM now() - min(created_at))::double precision
                           AS oldest_pending_age_seconds
                FROM moderation_results
                WHERE status = 'pending'
            ) AS pending
            CROSS JOIN (
                SELECT count(*) AS unpublished_count,
                       extract(epoch FROM now() - min(created_at))::double precision
                           AS oldest_unpublished_age_seconds
                FROM outbox
                WHERE published_at IS NULL
            ) AS unpublished
            CROSS JOIN (
                SELECT count(*) AS failed_last_hour
                FROM moderation_results
                WHERE status = 'failed' AND processed_at >= now() - interval '1 hour'
            ) AS failed
        """, STUCK_AFTER)
        return dict(row)


async def cleanup(connection: Connection) -> dict:
    async with connection.transaction():
        if not await connection.fetchval("SELECT pg_try_advisory_xact_lock($1)", CLEANUP_LOCK):
            return {"skipped": True}

        # Не трогаем неопубликованные события, в том числе при долгой аварии Kafka.
        published = await connection.fetchval("""
            WITH removed AS (
                DELETE FROM outbox WHERE published_at < now() - $1::interval
                RETURNING 1
            )
            SELECT count(*) FROM removed
        """, OUTBOX_RETENTION)
        processed = await connection.fetchval("""
            WITH removed AS (
                DELETE FROM processed_events p
                WHERE p.processed_at < now() - $1::interval
                  AND NOT EXISTS (SELECT 1 FROM outbox o WHERE o.event_id = p.event_id)
                RETURNING 1
            )
            SELECT count(*) FROM removed
        """, PROCESSED_RETENTION)
        return {"skipped": False, "outbox_deleted": published, "processed_deleted": processed}
