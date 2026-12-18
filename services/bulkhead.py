import asyncio

from observability.metrics import MODEL_IN_FLIGHT, MODEL_REJECTED
from services.moderation import moderation
from settings import MODEL_MAX_CONCURRENCY, MODEL_QUEUE_TIMEOUT_S


class ModelBusy(Exception):
    pass


class SyncPredictor:
    """Общий лимит для /predict и промахов /simple_predict в одном процессе API."""

    def __init__(self, limit: int, queue_timeout: float) -> None:
        # Ноль отключает ограничение для сравнительного прогона.
        self.slots = asyncio.Semaphore(limit) if limit else None
        self.queue_timeout = queue_timeout

    async def __call__(self, is_verified_seller: bool, images_qty: int) -> bool:
        if self.slots is not None:
            try:
                async with asyncio.timeout(self.queue_timeout):
                    await self.slots.acquire()
            except TimeoutError as exc:
                MODEL_REJECTED.inc()
                raise ModelBusy from exc

        try:
            with MODEL_IN_FLIGHT.track_inprogress():
                return await moderation.has_violation(is_verified_seller, images_qty)
        finally:
            if self.slots is not None:
                self.slots.release()


sync_predict = SyncPredictor(MODEL_MAX_CONCURRENCY, MODEL_QUEUE_TIMEOUT_S)
