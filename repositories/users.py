from asyncpg import Connection


class UsersRepository:
    def __init__(self, connection: Connection) -> None:
        self.connection = connection

    async def create(
        self,
        *,
        user_id: int,
        first_name: str,
        last_name: str,
        is_verified: bool,
        violations_qty: int,
    ) -> None:
        await self.connection.execute(
            """
            INSERT INTO users (id, first_name, last_name, is_verified, violations_qty)
            VALUES ($1, $2, $3, $4, $5)
            """,
            user_id,
            first_name,
            last_name,
            is_verified,
            violations_qty,
        )
