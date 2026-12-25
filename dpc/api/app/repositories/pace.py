"""The protected record (campaign impression pace) and the registered generations (ЛР6)."""

from psycopg import AsyncConnection


async def lock_resource(conn: AsyncConnection) -> None:
    """Registration and every write take the same lock: their order in the history is the real order."""
    await conn.execute("SELECT pg_advisory_xact_lock(629)")


async def current_generation(conn: AsyncConnection) -> int | None:
    cur = await conn.execute("SELECT max(generation) AS g FROM role_generation")
    return (await cur.fetchone())["g"]


async def register(conn: AsyncConnection, owner: str, generation: int) -> None:
    await conn.execute(
        """INSERT INTO role_generation (generation, owner, registered_at) VALUES (%s, %s, clock_timestamp())
           ON CONFLICT (generation) DO NOTHING""",
        (generation, owner),
    )


async def apply_delta(conn: AsyncConnection, campaign_id: str, delta: int, generation: int) -> dict:
    cur = await conn.execute(
        """INSERT INTO campaign_pace (campaign_id, impressions_per_hour, generation) VALUES (%(c)s, greatest(0, %(d)s), %(g)s)
           ON CONFLICT (campaign_id) DO UPDATE
              SET impressions_per_hour = greatest(0, campaign_pace.impressions_per_hour + %(d)s),
                  generation = %(g)s, updated_at = clock_timestamp()
        RETURNING campaign_id, impressions_per_hour, generation""",
        {"c": campaign_id, "d": delta, "g": generation},
    )
    return await cur.fetchone()


async def record(
    conn: AsyncConnection, campaign_id: str, value: int, owner: str, generation: int, accepted: bool, reason: str | None
) -> None:
    await conn.execute(
        """INSERT INTO pace_history (campaign_id, impressions_per_hour, owner, generation, accepted, reason, at)
           VALUES (%s, %s, %s, %s, %s, %s, clock_timestamp())""",
        (campaign_id, value, owner, generation, accepted, reason),
    )


async def value(conn: AsyncConnection, campaign_id: str) -> int:
    cur = await conn.execute("SELECT impressions_per_hour FROM campaign_pace WHERE campaign_id = %s", (campaign_id,))
    row = await cur.fetchone()
    return row["impressions_per_hour"] if row else 0


async def history(conn: AsyncConnection, limit: int) -> tuple[list[dict], list[dict]]:
    cur = await conn.execute(
        """SELECT id, campaign_id, impressions_per_hour, owner, generation, accepted, reason, at
             FROM pace_history ORDER BY id DESC LIMIT %s""",
        (limit,),
    )
    writes = await cur.fetchall()
    cur = await conn.execute("SELECT owner, generation FROM role_generation ORDER BY generation")
    return writes, await cur.fetchall()


async def check(conn: AsyncConnection) -> dict:
    """Accepted writes whose generation is older than the newest one registered before them."""
    cur = await conn.execute(
        """SELECT count(*) FILTER (WHERE accepted) AS accepted,
                  count(*) FILTER (WHERE NOT accepted) AS rejected,
                  count(*) FILTER (WHERE accepted AND generation < (
                      SELECT max(g.generation) FROM role_generation g WHERE g.registered_at <= h.at)) AS stale_accepted
             FROM pace_history h"""
    )
    return await cur.fetchone()
