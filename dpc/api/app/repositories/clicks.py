from psycopg import AsyncConnection

_COLUMNS = (
    "id, click_id, campaign_id, cost_minor, state, reason, accepted_at, finished_at, idempotency_key, request_hash"
)


async def insert(conn: AsyncConnection, request_id: str, body: dict, key: str | None, body_hash: str) -> dict | None:
    """None if this click_id or this Idempotency-Key is already accepted (UNIQUE constraints)."""
    cur = await conn.execute(
        f"""INSERT INTO click_request (id, click_id, campaign_id, cost_minor, idempotency_key, request_hash)
            VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING RETURNING {_COLUMNS}""",
        (request_id, body["click_id"], body["campaign_id"], body["cost_minor"], key, body_hash),
    )
    return await cur.fetchone()


async def find_existing(conn: AsyncConnection, click_id: str, key: str | None) -> dict | None:
    cur = await conn.execute(
        f"SELECT {_COLUMNS} FROM click_request WHERE click_id = %s OR (%s::text IS NOT NULL AND idempotency_key = %s)",
        (click_id, key, key),
    )
    return await cur.fetchone()


async def get(conn: AsyncConnection, request_id: str) -> dict | None:
    cur = await conn.execute(f"SELECT {_COLUMNS} FROM click_request WHERE id = %s", (request_id,))
    return await cur.fetchone()


async def set_state(conn: AsyncConnection, request_id: str, state: str, reason: str | None = None) -> None:
    final = state in ("done", "rejected", "failed")
    await conn.execute(
        """UPDATE click_request SET state = %s, reason = %s,
                  finished_at = CASE WHEN %s THEN now() ELSE finished_at END
            WHERE id = %s""",
        (state, reason, final, request_id),
    )


async def unfinished(conn: AsyncConnection) -> list[dict]:
    """Requests accepted before a crash: the queue is in memory, the guide does not require them
    to survive, they are marked failed on start so every accepted request has a final state."""
    cur = await conn.execute(
        "UPDATE click_request SET state = 'failed', reason = 'api restarted', finished_at = now() "
        "WHERE state IN ('queued', 'processing') RETURNING id"
    )
    return await cur.fetchall()
