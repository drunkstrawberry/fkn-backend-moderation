from asyncpg import Connection, Record


class ItemsRepository:
    def __init__(self, connection: Connection) -> None:
        self.connection = connection

    async def create(
        self,
        *,
        item_id: int,
        seller_id: int,
        name: str,
        description: str,
        category: int,
        images_qty: int,
    ) -> None:
        await self.connection.execute(
            """
            INSERT INTO items (id, seller_id, name, description, category, images_qty)
            VALUES ($1, $2, $3, $4, $5, $6)
            """,
            item_id,
            seller_id,
            name,
            description,
            category,
            images_qty,
        )

    async def get_prediction_data(self, item_id: int) -> Record | None:
        return await self.connection.fetchrow(
            """
            SELECT users.is_verified, items.images_qty
            FROM items
            JOIN users ON users.id = items.seller_id
            WHERE items.id = $1 AND NOT items.is_closed
            FOR SHARE OF items
            """,
            item_id,
        )

    async def is_closed(self, item_id: int) -> bool:
        return await self.connection.fetchval(
            "SELECT is_closed FROM items WHERE id = $1", item_id
        ) is True
