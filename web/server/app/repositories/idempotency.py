from psycopg import AsyncConnection
from psycopg.types.json import Jsonb


async def lock_key(conn: AsyncConnection, user_id: str, key: str) -> bool:
    """Transaction-level advisory lock on (user, key): False if another request holds it now."""
    cur = await conn.execute("SELECT pg_try_advisory_xact_lock(hashtextextended(%s, 0)) AS ok", (f"{user_id}/{key}",))
    return (await cur.fetchone())["ok"]


async def find(conn: AsyncConnection, user_id: str, key: str) -> dict | None:
    cur = await conn.execute(
        """SELECT operation, request_hash, response_code, response_body, location
             FROM idempotency_key WHERE user_id = %s AND key = %s AND expires_at > now()""",
        (user_id, key),
    )
    return await cur.fetchone()


async def save(
    conn: AsyncConnection,
    user_id: str,
    key: str,
    operation: str,
    request_hash: str,
    code: int,
    body: dict,
    location: str | None,
    ttl_hours: int,
) -> None:
    """In the SAME transaction as the operation: the key exists if and only if the change does.
    An expired row with the same key (not cleaned yet) is replaced."""
    await conn.execute(
        """INSERT INTO idempotency_key (user_id, key, operation, request_hash, status, response_code,
                                        response_body, location, expires_at)
           VALUES (%(user)s, %(key)s, %(op)s, %(hash)s, 'done', %(code)s, %(body)s, %(location)s,
                   now() + make_interval(hours => %(ttl)s))
           ON CONFLICT (user_id, key) DO UPDATE SET
               operation = EXCLUDED.operation, request_hash = EXCLUDED.request_hash, status = 'done',
               response_code = EXCLUDED.response_code, response_body = EXCLUDED.response_body,
               location = EXCLUDED.location, created_at = now(), expires_at = EXCLUDED.expires_at
           WHERE idempotency_key.expires_at <= now()""",
        {
            "user": user_id,
            "key": key,
            "op": operation,
            "hash": request_hash,
            "code": code,
            "body": Jsonb(body),
            "location": location,
            "ttl": ttl_hours,
        },
    )


async def delete_expired(conn: AsyncConnection, batch: int) -> int:
    """Expired keys are removed in small batches, so the cleanup never holds long locks."""
    cur = await conn.execute(
        """DELETE FROM idempotency_key WHERE ctid IN (
               SELECT ctid FROM idempotency_key WHERE expires_at <= now() LIMIT %s)""",
        (batch,),
    )
    return cur.rowcount
