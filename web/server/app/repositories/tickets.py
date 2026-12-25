from datetime import datetime

from psycopg import AsyncConnection


async def create(conn: AsyncConnection, ticket_hash: str, user_id: str, session_id: str, expires_at: datetime) -> None:
    await conn.execute(
        "INSERT INTO ws_ticket (ticket_hash, user_id, session_id, expires_at) VALUES (%s, %s, %s, %s)",
        (ticket_hash, user_id, session_id, expires_at),
    )


async def use(conn: AsyncConnection, ticket_hash: str) -> dict | None:
    """One-time: the conditional UPDATE lets exactly one connection take a fresh, unused ticket.
    The session must still exist (logout deletes it, and its tickets with it)."""
    cur = await conn.execute(
        """UPDATE ws_ticket SET used_at = now()
            WHERE ticket_hash = %s AND used_at IS NULL AND expires_at > now()
        RETURNING user_id, session_id""",
        (ticket_hash,),
    )
    return await cur.fetchone()
