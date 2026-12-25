"""The worker's part of the publication (O4.3): external call, then one local transaction.

1. skip the event if this handler already processed it (processed_message);
2. operation -> running;
3. POST {EXTERNAL_ROUTE} of the simulator with Idempotency-Key = operation id and a bounded
   timeout - no database transaction is open during the call. 503 or timeout = temporary:
   retry with a growing pause (1, 2, 4 ... 10 s) until it answers; the operation stays running;
4. ONE transaction: processed mark + operation result + campaign state + notification + event.
   A crash between 3 and 4 repeats the call with the same key: the simulator returns the
   remembered result and creates no second publication.
"""

import asyncio

import httpx

from .. import config, db
from ..faults import fault
from ..jsonlog import log
from ..repositories import campaigns, operations, processed
from . import events

HANDLER = "publisher-of-campaigns"
REQUESTED = events.TYPE_PREFIX + "campaign.publication.requested"


class Stopping(Exception):
    """SIGTERM during retries: leave the message uncommitted, it comes again after restart."""


async def call_network(http: httpx.AsyncClient, op_id: str, data: dict, stop: asyncio.Event) -> dict:
    pause = 1.0
    while True:
        try:
            reply = await http.post(config.EXTERNAL_ROUTE, json=data, headers={"Idempotency-Key": op_id})
            if reply.status_code == 200:
                return reply.json()
            log("external.unavailable", operation_id=op_id, status=reply.status_code)
        except httpx.HTTPError as exc:
            log("external.unavailable", operation_id=op_id, error=type(exc).__name__)
        if stop.is_set():
            raise Stopping
        await asyncio.sleep(pause)
        pause = min(pause * 2, 10.0)


async def handle_requested(event: dict, http: httpx.AsyncClient, stop: asyncio.Event) -> None:
    data, event_id = event["data"], event["id"]
    op_id = data["operation_id"]
    async with db.connection() as conn:
        if await processed.is_processed(conn, HANDLER, event_id):
            log("event.repeat_skipped", event_id=event_id)
            return
        async with conn.transaction():
            op = await operations.get(conn, op_id)
            if op is None or op["status"] in ("succeeded", "failed"):
                await processed.mark(conn, HANDLER, event_id)
                return
            await operations.set_status(conn, op_id, "running")

    result = await call_network(http, op_id, {"campaign_id": data["campaign_id"], "title": data["title"]}, stop)
    fault("after_external_before_commit")  # O4.4: the publication exists, the local result does not

    async with db.connection() as conn, conn.transaction():
        if not await processed.mark(conn, HANDLER, event_id):
            return  # another worker finished it meanwhile
        await _record(conn, op, result)
    log("publication.finished", operation_id=op_id, status=result.get("status"))


async def _record(conn, op: dict, result: dict) -> None:
    campaign_id, owner = op["campaign_id"], op["user_id"]
    if result.get("status") == "accepted":
        activated = await campaigns.set_status(conn, campaign_id, "active", allowed_from=("draft",))
        outcome = {"publication_id": result.get("effect_id"), "activated": activated}
        await operations.set_status(conn, op["id"], "succeeded", outcome)
        await events.notify(conn, owner, "campaign.published", {"campaign_id": campaign_id, **outcome})
        await events.domain_event(conn, "campaign.published", campaign_id, outcome)
    else:
        reason = result.get("reason", "rejected by the advertising network")
        await operations.set_status(conn, op["id"], "failed", {"reason": reason})
        await events.notify(conn, owner, "campaign.rejected", {"campaign_id": campaign_id, "reason": reason})
