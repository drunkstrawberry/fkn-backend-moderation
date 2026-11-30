import logging
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request, status
from pydantic import BeforeValidator

from repositories.items import ItemsRepository
from repositories.moderation import ModerationRulesRepository
from schemas import ErrorResponse, PredictRequest, ValidationErrorResponse
from services.moderation import ModerationService

router = APIRouter()
logger = logging.getLogger(__name__)
moderation = ModerationService(ModerationRulesRepository())


@router.post(
    "/predict",
    response_description="true при нарушении, false при его отсутствии",
    responses={
        400: {"model": ValidationErrorResponse, "description": "Некорректный запрос"},
        "4XX": {"model": ErrorResponse, "description": "Другая ошибка клиента"},
        500: {"model": ErrorResponse, "description": "Ошибка модерации"},
    },
)
def predict(ad: PredictRequest) -> bool:
    try:
        return moderation.has_violation(ad.is_verified_seller, ad.images_qty)
    except Exception as exc:
        logger.exception("Ошибка при проверке объявления")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Не удалось проверить объявление",
        ) from exc


def validate_item_id(value: str) -> str:
    if not value.isascii() or not value.isdecimal():
        raise ValueError("item_id должен быть положительным целым числом")
    return value


@router.post(
    "/simple_predict",
    response_description="true при нарушении, false при его отсутствии",
    responses={
        400: {"model": ValidationErrorResponse, "description": "Некорректный запрос"},
        404: {"model": ErrorResponse, "description": "Объявление не найдено"},
        "4XX": {"model": ErrorResponse, "description": "Другая ошибка клиента"},
        500: {"model": ErrorResponse, "description": "Ошибка модерации"},
    },
)
async def simple_predict(
    item_id: Annotated[int, BeforeValidator(validate_item_id), Query(gt=0, le=2**63 - 1)],
    request: Request,
) -> bool:
    try:
        async with request.app.state.db_pool.acquire() as connection:
            data = await ItemsRepository(connection).get_prediction_data(item_id)
        if data is not None:
            return moderation.has_violation(data["is_verified"], data["images_qty"])
    except Exception as exc:
        logger.exception("Ошибка при проверке объявления %s", item_id)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Не удалось проверить объявление",
        ) from exc

    raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND, detail="Объявление не найдено"
    )
