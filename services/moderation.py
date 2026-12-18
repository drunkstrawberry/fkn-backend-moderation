from asyncio import sleep, timeout
from random import random, uniform

from observability.metrics import MODEL_DURATION, MODEL_PREDICTIONS
from repositories.moderation import ModerationRulesRepository
from settings import MODEL_DELAY_MAX_S, MODEL_DELAY_MIN_S, MODEL_FAILURE_RATE, MODEL_TIMEOUT_S


class ModelError(Exception):
    pass


class ModelTimeout(TimeoutError):
    pass


class ModerationService:
    def __init__(self, rules: ModerationRulesRepository) -> None:
        self.rules = rules

    async def has_violation(self, is_verified_seller: bool, images_qty: int) -> bool:
        result = "error"
        with MODEL_DURATION.time():
            try:
                async with timeout(MODEL_TIMEOUT_S):
                    await sleep(uniform(MODEL_DELAY_MIN_S, MODEL_DELAY_MAX_S))
                    if random() < MODEL_FAILURE_RATE:
                        raise ModelError("Модель недоступна")
                    violation = (
                        not is_verified_seller
                        and images_qty < self.rules.minimum_images_for_unverified_seller()
                    )
                    result = "violation" if violation else "ok"
                    return violation
            except TimeoutError as exc:
                result = "timeout"
                raise ModelTimeout("Превышено время ожидания модели") from exc
            finally:
                MODEL_PREDICTIONS.labels(result).inc()


moderation = ModerationService(ModerationRulesRepository())
