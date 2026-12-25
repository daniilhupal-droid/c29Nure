from psycopg import AsyncConnection


async def get_by_login(conn: AsyncConnection, login: str) -> dict | None:
    cur = await conn.execute("SELECT id, login, password_hash, role, tz FROM app_user WHERE login = %s", (login,))
    return await cur.fetchone()
