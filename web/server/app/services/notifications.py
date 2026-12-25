"""Notification feed (O5.3) and one-time WebSocket tickets (O5.1)."""

import hashlib
import secrets
from datetime import UTC, datetime, timedelta

from c29_shared.web_models import Notification, NotificationHead, NotificationPage, WsTicket

from .. import config, db
from ..repositories import notifications, tickets


async def feed(user: dict, after: int, limit: int) -> NotificationPage:
    async with db.connection() as conn:
        rows = await notifications.after(conn, user["id"], after, limit)
    return NotificationPage(items=[Notification(**row) for row in rows])


async def head(user: dict) -> NotificationHead:
    async with db.connection() as conn:
        return NotificationHead(position=await notifications.head(conn, user["id"]))


def ticket_hash(ticket: str) -> str:
    return hashlib.sha256(ticket.encode()).hexdigest()


async def new_ticket(user: dict) -> WsTicket:
    ticket = secrets.token_urlsafe(24)
    expires_at = datetime.now(UTC) + timedelta(seconds=config.TICKET_TTL_S)
    async with db.connection() as conn, conn.transaction():
        await tickets.create(conn, ticket_hash(ticket), user["id"], user["session_id"], expires_at)
    return WsTicket(ticket=ticket, expires_at=expires_at)


async def use_ticket(ticket: str) -> dict | None:
    async with db.connection() as conn, conn.transaction():
        return await tickets.use(conn, ticket_hash(ticket))
