import asyncio

from asyncpg import Connection

from jobs.cron import run
from repositories.maintenance import STUCK_AFTER, queue_state


async def collect_metrics(connection: Connection) -> dict:
    metrics = await queue_state(connection)
    if metrics.get("skipped"):
        return metrics
    oldest = metrics["oldest_unpublished_age_seconds"] or 0
    metrics["alert"] = metrics["stuck_count"] > 0 or oldest > STUCK_AFTER.total_seconds()
    return metrics


if __name__ == "__main__":
    raise SystemExit(asyncio.run(run("moderation_monitor", collect_metrics)))
