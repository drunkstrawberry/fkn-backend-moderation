import logging

from asyncpg import Pool

from clients.postgres import acquire
from repositories.outbox import OutboxRepository
from repositories.tasks import ModerationTasksRepository
from schemas import ModerationAccepted
from storage.predictions import PredictionCache

logger = logging.getLogger(__name__)


async def submit_moderation(
    pool: Pool, cache: PredictionCache, item_id: int
) -> ModerationAccepted | None:
    async with acquire(pool) as connection, connection.transaction():
        task = await ModerationTasksRepository(connection, cache).create(item_id)
        if task is None:
            return None
        await OutboxRepository(connection).create_moderation_event(
            task["task_id"], item_id, task["created_at"]
        )
    logger.info("Задача %s сохранена вместе с событием outbox", task["task_id"])
    return ModerationAccepted(task_id=task["task_id"], status=task["status"])
