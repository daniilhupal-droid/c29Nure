from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

_COLUMNS = "id, kind, campaign_id, user_id, status, version, result, created_at, updated_at"


async def insert(conn: AsyncConnection, op_id: str, user_id: str, campaign_id: str) -> dict:
    cur = await conn.execute(
        f"""INSERT INTO operation (id, user_id, campaign_id, kind) VALUES (%s, %s, %s, 'publication')
            RETURNING {_COLUMNS}""",
        (op_id, user_id, campaign_id),
    )
    return await cur.fetchone()


async def get(conn: AsyncConnection, op_id: str, user_id: str | None = None) -> dict | None:
    """user_id=None only for the worker; the HTTP route always passes the owner (O4.1)."""
    cur = await conn.execute(
        f"SELECT {_COLUMNS} FROM operation WHERE id = %s AND (%s::text IS NULL OR user_id = %s)",
        (op_id, user_id, user_id),
    )
    return await cur.fetchone()


async def set_status(conn: AsyncConnection, op_id: str, status: str, result: dict | None = None) -> None:
    await conn.execute(
        """UPDATE operation SET status = %s, result = %s, version = version + 1, updated_at = now()
            WHERE id = %s""",
        (status, Jsonb(result) if result is not None else None, op_id),
    )
