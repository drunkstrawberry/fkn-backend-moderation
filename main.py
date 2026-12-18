from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from observability.metrics import POOL_LIMIT, POOL_USED
from observability.middleware import PrometheusMiddleware
from observability.tracing import TraceMiddleware, configure_logging
from repositories.database import DatabaseUnavailable
from repositories.predictions import PredictionsRepository
from routers.health import router as health_router
from routers.predict import router as predict_router
from schemas import ValidationErrorResponse, ValidationIssue
from services.bulkhead import ModelBusy
from services.moderation import ModelError, ModelTimeout
from settings import database_url
from storage.predictions import PredictionCache, redis_client


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with asyncpg.create_pool(database_url(), min_size=0) as pool, redis_client() as redis:
        POOL_LIMIT.set(pool.get_max_size())
        POOL_USED.set_function(lambda: pool.get_size() - pool.get_idle_size())
        app.state.db_pool = pool
        app.state.cache = PredictionCache(redis)
        app.state.predictions = PredictionsRepository(pool, app.state.cache)
        yield


configure_logging("api")
app = FastAPI(title="Модерация объявлений", lifespan=lifespan)
app.add_middleware(PrometheusMiddleware)
app.add_middleware(TraceMiddleware)
app.include_router(health_router)
app.include_router(predict_router)


@app.exception_handler(ModelBusy)
async def model_busy(_request: Request, _exc: ModelBusy) -> JSONResponse:
    return JSONResponse(
        {"detail": "Модель занята. Повторите запрос позже"},
        status_code=503,
        headers={"Retry-After": "1"},
    )


@app.exception_handler(Exception)
async def unexpected_error(request: Request, _exc: Exception) -> JSONResponse:
    # Необработанную ошибку Starlette превращает в ответ за пределами middleware.
    return JSONResponse(
        {"detail": "Внутренняя ошибка сервиса"},
        status_code=500,
        headers={"X-Request-ID": request.state.trace_id},
    )


@app.exception_handler(ModelTimeout)
async def model_timeout(_request: Request, _exc: ModelTimeout) -> JSONResponse:
    return JSONResponse(
        {"detail": "Модель не ответила вовремя. Отправьте объявление через /async_predict"},
        status_code=503,
    )


@app.exception_handler(ModelError)
async def model_error(_request: Request, exc: ModelError) -> JSONResponse:
    return JSONResponse({"detail": str(exc)}, status_code=500)


@app.exception_handler(DatabaseUnavailable)
async def database_unavailable(_request: Request, _exc: DatabaseUnavailable) -> JSONResponse:
    return JSONResponse({"detail": "База данных недоступна. Повторите запрос позже"}, status_code=503)


@app.get("/")
async def root() -> dict[str, str]:
    return {"message": "Hello World"}


@app.exception_handler(RequestValidationError)
async def handle_validation_error(
    _request: Request, exc: RequestValidationError
) -> JSONResponse:
    response = ValidationErrorResponse(
        detail=[
            ValidationIssue(loc=error["loc"], msg=error["msg"], type=error["type"])
            for error in exc.errors()
        ]
    )
    return JSONResponse(
        status_code=status.HTTP_400_BAD_REQUEST, content=response.model_dump(mode="json")
    )
