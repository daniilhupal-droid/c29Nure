from psycopg import AsyncConnection


async def windows(conn: AsyncConnection) -> list[dict]:
    cur = await conn.execute(
        """SELECT campaign_id, window_start, window_end, impressions, clicks, batch_id, written_at
             FROM panel_window ORDER BY window_start, campaign_id"""
    )
    return await cur.fetchall()
