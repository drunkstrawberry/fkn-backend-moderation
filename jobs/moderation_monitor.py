import asyncio
import fcntl
import json
from datetime import UTC, datetime

import asyncpg

from settings import LOGS_DIR, database_url


async def collect_metrics() -> dict:
    connection = await asyncpg.connect(database_url(), timeout=5, command_timeout=5)
    try:
        return dict(await connection.fetchrow("""
            SELECT pending.*, unpublished.*, failed.*
            FROM (
                SELECT count(*) AS pending_count,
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
        """))
    finally:
        await connection.close()


def main() -> None:
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    with (LOGS_DIR / "moderation_monitor.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return

        record = {"timestamp": datetime.now(UTC).isoformat()}
        try:
            metrics = asyncio.run(collect_metrics())
            record.update(metrics, ok=True, alert=(metrics["oldest_pending_age_seconds"] or 0) > 600)
        except (OSError, asyncpg.PostgresError, asyncpg.InterfaceError) as error:
            record.update(ok=False, error=str(error))

        with (LOGS_DIR / "moderation_monitor.log").open("a", encoding="utf-8") as file:
            file.write(json.dumps(record, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
