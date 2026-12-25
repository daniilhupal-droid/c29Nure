"""Events of the transactional outbox (O4.2) in the CloudEvents 1.0 envelope (Д4.1).

Every event is written to the outbox in the same transaction as the change it describes; the
publisher process sends it to Kafka later. The event id is created once, here, and stays the
same on every resend, so consumers can skip repeats by (handler, event id)."""

import uuid
from datetime import UTC, datetime

from psycopg import AsyncConnection

from .. import config
from ..repositories import notifications, outbox

TYPE_PREFIX = "ua.nure.c29."


def cloud_event(kind: str, subject: str, data: dict) -> dict:
    return {
        "specversion": "1.0",
        "id": str(uuid.uuid4()),
        "source": "/c29/web",
        "type": TYPE_PREFIX + kind,
        "subject": subject,
        "time": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "datacontenttype": "application/json",
        "data": data,
    }


async def domain_event(conn: AsyncConnection, kind: str, campaign_id: str, data: dict) -> None:
    """domain-events, key = campaign id: events of one campaign keep their order in Kafka."""
    event = cloud_event(kind, campaign_id, {"campaign_id": campaign_id, **data})
    await outbox.add(conn, event["id"], config.DOMAIN_TOPIC, campaign_id, event)


async def notify(conn: AsyncConnection, user_id: str, kind: str, payload: dict) -> None:
    """A feed row (O5.3) and its copy for the gateways (O5.2), in the caller's transaction."""
    row = await notifications.add(conn, user_id, kind, payload)
    data = {"user_id": user_id, **row, "created_at": row["created_at"].isoformat()}
    event = cloud_event("notification", user_id, data)
    await outbox.add(conn, event["id"], config.NOTIFY_TOPIC, user_id, event)


async def session_closed(conn: AsyncConnection, user_id: str, session_id: str) -> None:
    """Explicit signal of logout to every gateway: close the WebSocket of this session (1008)."""
    event = cloud_event("session.closed", user_id, {"user_id": user_id, "session_id": session_id})
    await outbox.add(conn, event["id"], config.NOTIFY_TOPIC, user_id, event)
