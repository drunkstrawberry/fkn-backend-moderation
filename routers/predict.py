import logging
from functools import partial
from typing import Annotated

from fastapi import APIRouter, BackgroundTasks, HTTPException, Path, Query, Request, status
from pydantic import BeforeValidator

from clients.postgres import DatabaseUnavailable
from schemas import (
    MAX_ID,
    AsyncPredictRequest,
    ErrorResponse,
    ModerationAccepted,
    ModerationResult,
    PredictRequest,
    ValidationErrorResponse,
)
from services.audit import write_prediction
from services.bulkhead import ModelBusy, sync_predict
from services.moderation import ModelError, ModelTimeout
from services.submission import submit_moderation

router = APIRouter()
logger = logging.getLogger(__name__)


@router.post(
    "/predict",
    response_description="true при нарушении, false при его отсутствии",
    responses={
        503: {"model": ErrorResponse, "description": "Сервис временно недоступен"},
        400: {"model": ValidationErrorResponse, "description": "Некорректный запрос"},
        "4XX": {"model": ErrorResponse, "description": "Другая ошибка клиента"},
        500: {"model": ErrorResponse, "description": "Ошибка модерации"},
    },
)
async def predict(ad: PredictRequest, background_tasks: BackgroundTasks) -> bool:
    try:
        is_violation = await sync_predict(ad.is_verified_seller, ad.images_qty)
    except (ModelBusy, ModelTimeout, ModelError):
        raise
    except Exception as exc:
        logger.exception("Ошибка при проверке объявления")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Не удалось проверить объявление",
        ) from exc

    background_tasks.add_task(write_prediction, ad.item_id, is_violation, "/predict")
    return is_violation


def validate_id(value: str, *, field: str) -> str:
    if not value.isascii() or not value.isdecimal():
        raise ValueError(f"{field} должен быть положительным целым числом")
    return value


ItemId = Annotated[
    int, BeforeValidator(partial(validate_id, field="item_id")), Query(gt=0, le=MAX_ID)
]


@router.post(
    "/simple_predict",
    response_description="true при нарушении, false при его отсутствии",
    responses={
        503: {"model": ErrorResponse, "description": "Сервис временно недоступен"},
        400: {"model": ValidationErrorResponse, "description": "Некорректный запрос"},
        404: {"model": ErrorResponse, "description": "Объявление не найдено"},
        "4XX": {"model": ErrorResponse, "description": "Другая ошибка клиента"},
        500: {"model": ErrorResponse, "description": "Ошибка модерации"},
    },
)
async def simple_predict(
    item_id: ItemId,
    request: Request,
    background_tasks: BackgroundTasks,
) -> bool:
    try:
        is_violation = await request.app.state.predictions.get_or_predict(
            item_id, sync_predict
        )
        if is_violation is not None:
            background_tasks.add_task(write_prediction, item_id, is_violation, "/simple_predict")
            return is_violation
    except (ModelBusy, ModelTimeout, ModelError, DatabaseUnavailable):
        raise
    except Exception as exc:
        logger.exception("Ошибка при проверке объявления %s", item_id)
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Не удалось проверить объявление",
        ) from exc

    raise HTTPException(
        status_code=status.HTTP_404_NOT_FOUND, detail="Объявление не найдено"
    )


@router.post(
    "/async_predict",
    status_code=status.HTTP_202_ACCEPTED,
    responses={
        503: {"model": ErrorResponse, "description": "Сервис временно недоступен"},
        400: {"model": ValidationErrorResponse, "description": "Некорректный запрос"},
        404: {"model": ErrorResponse, "description": "Объявление не найдено"},
    },
)
async def async_predict(ad: AsyncPredictRequest, request: Request) -> ModerationAccepted:
    state = request.app.state
    task = await submit_moderation(state.db_pool, state.cache, ad.item_id)
    if task is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Объявление не найдено")
    return task


@router.get(
    "/moderation_result/{task_id}",
    responses={
        503: {"model": ErrorResponse, "description": "Сервис временно недоступен"},
        400: {"model": ValidationErrorResponse, "description": "Некорректный идентификатор"},
        404: {"model": ErrorResponse, "description": "Задача не найдена"},
    },
)
async def moderation_result(
    task_id: Annotated[
        int, BeforeValidator(partial(validate_id, field="task_id")), Path(gt=0, le=MAX_ID)
    ],
    request: Request,
) -> ModerationResult:
    task = await request.app.state.predictions.get_result(task_id)
    if task is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Задача не найдена")
    return task


@router.post(
    "/close",
    status_code=status.HTTP_204_NO_CONTENT,
    responses={
        503: {"model": ErrorResponse, "description": "Сервис временно недоступен"},
        400: {"model": ValidationErrorResponse, "description": "Некорректный идентификатор"},
        404: {"model": ErrorResponse, "description": "Объявление не найдено"},
    },
)
async def close(item_id: ItemId, request: Request) -> None:
    closed = await request.app.state.predictions.close(item_id)
    if not closed:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Объявление не найдено")
