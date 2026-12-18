import asyncio

import asyncpg
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from redis.exceptions import RedisError

from repositories.database import DatabaseUnavailable, acquire

router = APIRouter()


@router.get("/metrics", include_in_schema=False)
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@router.get("/health/live")
async def live() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/health/ready")
async def ready(request: Request) -> JSONResponse:
    state = request.app.state
    try:
        async with asyncio.timeout(0.5), acquire(state.db_pool) as connection:
            await connection.fetchval("SELECT 1")
    except (DatabaseUnavailable, asyncpg.PostgresError, asyncpg.InterfaceError, TimeoutError):
        return JSONResponse({"status": "unavailable", "dependency": "postgres"}, status_code=503)

    try:
        async with asyncio.timeout(0.25):
            await state.cache.redis.ping()
    except (RedisError, OSError):
        return JSONResponse({"status": "degraded", "dependency": "redis"})
    return JSONResponse({"status": "ok"})
