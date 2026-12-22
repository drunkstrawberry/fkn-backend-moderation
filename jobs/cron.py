import asyncio
import json
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime

import asyncpg

from clients.postgres import acquire, create_pool
from observability.tracing import trace_context
from settings import LOGS_DIR


async def run(name: str, job: Callable[[asyncpg.Connection], Awaitable[dict]]) -> int:
    with trace_context(None) as trace_id:
        record = {"timestamp": datetime.now(UTC).isoformat(), "process": name, "trace_id": trace_id}
        try:
            async with create_pool() as pool, acquire(pool) as connection, asyncio.timeout(60):
                result = await job(connection)
            record.update(result, ok=True)
        except Exception as error:
            record.update(ok=False, error=f"{type(error).__name__}: {error}")

        LOGS_DIR.mkdir(parents=True, exist_ok=True)
        with (LOGS_DIR / f"{name}.log").open("a", encoding="utf-8") as file:
            file.write(json.dumps(record, ensure_ascii=False) + "\n")
        return 0 if record["ok"] else 1
