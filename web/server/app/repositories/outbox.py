from psycopg import AsyncConnection
from psycopg.types.json import Jsonb


async def add(conn: AsyncConnection, event_id: str, topic: str, key: str, payload: dict) -> None:
    await conn.execute(
        "INSERT INTO outbox (id, topic, key, payload) VALUES (%s, %s, %s, %s)", (event_id, topic, key, Jsonb(payload))
    )


async def lock_pending(conn: AsyncConnection, limit: int) -> list[dict]:
    """SKIP LOCKED: two publishers never take the same rows; order by creation within a batch."""
    cur = await conn.execute(
        """SELECT id, topic, key, payload FROM outbox WHERE published_at IS NULL
            ORDER BY created_at, id LIMIT %s FOR UPDATE SKIP LOCKED""",
        (limit,),
    )
    return await cur.fetchall()


async def mark_published(conn: AsyncConnection, ids: list[str]) -> None:
    await conn.execute("UPDATE outbox SET published_at = now() WHERE id = ANY(%s)", (ids,))
