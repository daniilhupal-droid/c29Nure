"""Login, sessions and passwords (O3.1).

Opaque session token: 32 random bytes given to the client once; the database keeps only its
SHA-256, so a stolen database copy gives no working tokens. Any instance checks a token with one
query, which is why login works across app-a and app-b."""

import hashlib
import hmac
import os
import secrets
import uuid
from datetime import UTC, datetime, timedelta

from .. import config, db
from ..problems import Problem
from ..repositories import sessions, users
from . import events

_ITERATIONS = 200_000


def hash_password(password: str) -> str:
    salt = os.urandom(12).hex()
    digest = hashlib.pbkdf2_hmac("sha256", password.encode(), bytes.fromhex(salt), _ITERATIONS).hex()
    return f"pbkdf2_sha256${_ITERATIONS}${salt}${digest}"


def verify_password(password: str, stored: str) -> bool:
    try:
        _, iterations, salt, digest = stored.split("$")
    except ValueError:
        return False
    candidate = hashlib.pbkdf2_hmac("sha256", password.encode(), bytes.fromhex(salt), int(iterations)).hex()
    return hmac.compare_digest(candidate, digest)


def token_hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


async def login(login_name: str, password: str) -> tuple[str, datetime]:
    async with db.connection() as conn:
        user = await users.get_by_login(conn, login_name)
        # the same answer for an unknown login and a wrong password
        if user is None or not verify_password(password, user["password_hash"]):
            raise Problem(401, "invalid-credentials", "Wrong login or password")

        token = secrets.token_urlsafe(32)
        expires_at = datetime.now(UTC) + timedelta(hours=config.SESSION_TTL_H)
        async with conn.transaction():
            await sessions.create(conn, f"s-{uuid.uuid4().hex}", token_hash(token), user["id"], expires_at)
    return token, expires_at


async def authenticate(token: str) -> dict | None:
    async with db.connection() as conn:
        return await sessions.find_user(conn, token_hash(token))


async def logout(user: dict) -> None:
    async with db.connection() as conn, conn.transaction():
        await sessions.delete(conn, user["session_id"])
        await events.session_closed(conn, user["id"], user["session_id"])
