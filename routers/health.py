from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from clients import postgres, redis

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
    if not await postgres.is_ready(state.db_pool):
        return JSONResponse({"status": "unavailable", "dependency": "postgres"}, status_code=503)
    if not await redis.is_ready(state.cache.redis):
        return JSONResponse({"status": "degraded", "dependency": "redis"})
    return JSONResponse({"status": "ok"})
