from psycopg import AsyncConnection


async def is_processed(conn: AsyncConnection, handler: str, event_id: str) -> bool:
    cur = await conn.execute(
        "SELECT 1 FROM processed_message WHERE handler = %s AND event_id = %s", (handler, event_id)
    )
    return await cur.fetchone() is not None


async def mark(conn: AsyncConnection, handler: str, event_id: str) -> bool:
    """False if this handler already processed the event (the pair is the primary key)."""
    cur = await conn.execute(
        """INSERT INTO processed_message (handler, event_id) VALUES (%s, %s)
           ON CONFLICT DO NOTHING RETURNING event_id""",
        (handler, event_id),
    )
    return await cur.fetchone() is not None
