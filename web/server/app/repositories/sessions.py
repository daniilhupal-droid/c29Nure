from datetime import datetime

from psycopg import AsyncConnection


async def create(conn: AsyncConnection, session_id: str, token_hash: str, user_id: str, expires_at: datetime) -> None:
    await conn.execute(
        "INSERT INTO user_session (id, token_hash, user_id, expires_at) VALUES (%s, %s, %s, %s)",
        (session_id, token_hash, user_id, expires_at),
    )


async def find_user(conn: AsyncConnection, token_hash: str) -> dict | None:
    """The user of a live session: any instance answers the same, the session is in the database."""
    cur = await conn.execute(
        """SELECT s.id AS session_id, u.id, u.login, u.role, u.tz
             FROM user_session s JOIN app_user u ON u.id = s.user_id
            WHERE s.token_hash = %s AND s.expires_at > now()""",
        (token_hash,),
    )
    return await cur.fetchone()


async def delete(conn: AsyncConnection, session_id: str) -> None:
    await conn.execute("DELETE FROM user_session WHERE id = %s", (session_id,))
