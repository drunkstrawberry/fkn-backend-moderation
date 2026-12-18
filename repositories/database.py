from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg

from observability.metrics import POOL_TIMEOUTS
from settings import POOL_TIMEOUT_S


class DatabaseUnavailable(Exception):
    pass


@asynccontextmanager
async def acquire(pool: asyncpg.Pool) -> AsyncIterator[asyncpg.Connection]:
    try:
        try:
            connection = await pool.acquire(timeout=POOL_TIMEOUT_S)
        except TimeoutError:
            POOL_TIMEOUTS.inc()
            raise

        try:
            yield connection
        finally:
            # Без явного timeout asyncpg применяет лимит ожидания из acquire
            # и к сбросу сессии, даже если сам запрос уже успешно завершился.
            await pool.release(connection, timeout=2)
    except (
        OSError,
        asyncpg.PostgresConnectionError,
        asyncpg.CannotConnectNowError,
        asyncpg.TooManyConnectionsError,
    ) as exc:
        raise DatabaseUnavailable from exc
