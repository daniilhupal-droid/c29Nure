"""Idempotency keys of changing requests (O2.2).

One transaction holds the whole request:
  1. pg_try_advisory_xact_lock(user, key) - a concurrent request with the same key gets 409 at once;
  2. a stored answer for (user, key): the same body hash -> the same answer; another body -> 422;
  3. otherwise the operation runs and the answer is saved in the SAME transaction.
So after a commit both the change and the key exist, after a crash neither does: a repeat
(O2.3, after the answer was lost) returns the stored answer and changes nothing again.
Domain refusals (404, 409) are not stored: they changed nothing and are computed again."""

import hashlib
import json
from dataclasses import dataclass

from psycopg import AsyncConnection

from .. import config
from ..problems import Problem
from ..repositories import idempotency


@dataclass
class Stored:
    code: int
    body: dict
    location: str | None


def check_key(key: str | None) -> str:
    if not key:
        raise Problem(400, "idempotency-key-required", "Idempotency-Key header is required")
    if not 8 <= len(key) <= 128:
        raise Problem(400, "idempotency-key-invalid", "Idempotency-Key must be 8..128 characters")
    return key


def request_hash(operation: str, body: dict) -> str:
    canonical = json.dumps({"op": operation, "body": body}, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(canonical.encode()).hexdigest()


async def begin(conn: AsyncConnection, user_id: str, key: str, operation: str, body_hash: str) -> Stored | None:
    """Call inside the operation's transaction. Returns the stored answer of a repeat, or None."""
    if not await idempotency.lock_key(conn, user_id, key):
        raise Problem(
            409,
            "request-in-progress",
            "A request with this Idempotency-Key is still in progress",
            headers={"Retry-After": "1"},
        )
    row = await idempotency.find(conn, user_id, key)
    if row is None:
        return None
    if row["operation"] != operation or row["request_hash"] != body_hash:
        raise Problem(422, "idempotency-key-reused", "This Idempotency-Key was used with another request")
    return Stored(row["response_code"], row["response_body"], row["location"])


async def finish(conn: AsyncConnection, user_id: str, key: str, operation: str, body_hash: str, answer: Stored) -> None:
    await idempotency.save(
        conn, user_id, key, operation, body_hash, answer.code, answer.body, answer.location, config.IDEMPOTENCY_TTL_H
    )
