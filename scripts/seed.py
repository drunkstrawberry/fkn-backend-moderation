"""Создать 1000 тестовых объявлений для k6 на локальной базе."""
import asyncio

import asyncpg

from settings import database_url


async def main() -> None:
    db = await asyncpg.connect(database_url())
    try:
        async with db.transaction():
            await db.execute("""
                INSERT INTO users (id, first_name, last_name, is_verified, violations_qty)
                VALUES (1000000, 'Load', 'Test', false, 0)
                ON CONFLICT DO NOTHING
            """)
            await db.execute("""
                INSERT INTO advertisements (id, seller_id, name, description, category, images_qty)
                SELECT i, 1000000, 'Test ' || i, 'Load test', 1, i % 2
                FROM generate_series(1000001, 1001000) AS i
                ON CONFLICT DO NOTHING
            """)
            count = await db.fetchval("""
                SELECT count(*) FROM advertisements
                WHERE id BETWEEN 1000001 AND 1001000 AND seller_id = 1000000 AND NOT is_closed
            """)
            if count != 1000:
                raise RuntimeError("Нужна тестовая БД со свободным диапазоном 1000001–1001000")
            print(f"Готово объявлений: {count}")
    finally:
        await db.close()


if __name__ == "__main__":
    asyncio.run(main())
