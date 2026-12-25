from psycopg import AsyncConnection
from psycopg.types.json import Jsonb


async def add(conn: AsyncConnection, user_id: str, kind: str, payload: dict) -> dict:
    """Next position of the user's feed under the row lock of notification_head: positions are
    given in commit order, so a reader of `after=N` never misses a row that commits later."""
    cur = await conn.execute(
        """INSERT INTO notification_head (user_id, last_seq) VALUES (%s, 1)
           ON CONFLICT (user_id) DO UPDATE SET last_seq = notification_head.last_seq + 1
           RETURNING last_seq""",
        (user_id,),
    )
    seq = (await cur.fetchone())["last_seq"]
    cur = await conn.execute(
        """INSERT INTO notification (user_id, seq, type, payload) VALUES (%s, %s, %s, %s)
           RETURNING seq AS position, type AS kind, payload, created_at""",
        (user_id, seq, kind, Jsonb(payload)),
    )
    return await cur.fetchone()


async def after(conn: AsyncConnection, user_id: str, position: int, limit: int) -> list[dict]:
    cur = await conn.execute(
        """SELECT seq AS position, type AS kind, payload, created_at FROM notification
            WHERE user_id = %s AND seq > %s ORDER BY seq LIMIT %s""",
        (user_id, position, limit),
    )
    return await cur.fetchall()


async def head(conn: AsyncConnection, user_id: str) -> int:
    cur = await conn.execute("SELECT last_seq FROM notification_head WHERE user_id = %s", (user_id,))
    row = await cur.fetchone()
    return row["last_seq"] if row else 0
