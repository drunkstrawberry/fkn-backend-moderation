import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import asyncpg

from observability.metrics import POOL_TIMEOUTS
from settings import POOL_TIMEOUT_S, database_url


class DatabaseUnavailable(Exception):
    pass


TEMPORARY_DB_ERRORS = (
    DatabaseUnavailable,
    OSError,
    asyncpg.PostgresConnectionError,
    asyncpg.CannotConnectNowError,
    asyncpg.TooManyConnectionsError,
    asyncpg.TransactionRollbackError,
)


def create_pool() -> asyncpg.Pool:
    return asyncpg.create_pool(database_url(), min_size=0, timeout=5, command_timeout=15)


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
        raise DatabaseUnavailable(str(exc)) from exc


async def is_ready(pool: asyncpg.Pool) -> bool:
    try:
        async with asyncio.timeout(0.5), acquire(pool) as connection:
            await connection.fetchval("SELECT 1")
    except (DatabaseUnavailable, asyncpg.PostgresError, asyncpg.InterfaceError, TimeoutError):
        return False
    return True
