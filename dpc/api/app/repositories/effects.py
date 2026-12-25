from psycopg import AsyncConnection


async def lock_click(conn: AsyncConnection, click_id: str) -> None:
    """Two deliveries of the same effect wait for each other instead of racing."""
    await conn.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (click_id,))


async def get(conn: AsyncConnection, click_id: str) -> dict | None:
    cur = await conn.execute("SELECT click_id, decision, reason FROM click_effect WHERE click_id = %s", (click_id,))
    return await cur.fetchone()


async def insert(conn: AsyncConnection, click_id: str, campaign_id: str, decision: str, reason: str | None) -> None:
    await conn.execute(
        "INSERT INTO click_effect (click_id, campaign_id, decision, reason) VALUES (%s, %s, %s, %s)",
        (click_id, campaign_id, decision, reason),
    )
