"""Long operation (ЛР4): publish a draft in the advertising network (external simulator).

The HTTP request only records the operation and the event "publication requested" in one
transaction and answers 202 (O4.1). The worker process does the slow external call (O4.3)."""

import uuid

from c29_shared.web_models import Operation

from .. import db
from ..problems import Problem
from ..repositories import campaigns, operations
from . import events, idempotency


def to_model(row: dict) -> Operation:
    return Operation(**{key: row[key] for key in Operation.model_fields if key in row})


async def request(user: dict, key: str, campaign_id: str) -> idempotency.Stored:
    body_hash = idempotency.request_hash("publish", {"campaign_id": campaign_id})
    async with db.connection() as conn, conn.transaction():
        stored = await idempotency.begin(conn, user["id"], key, "publish", body_hash)
        if stored is not None:
            return stored  # the same key -> the same operation

        campaign = await campaigns.get(conn, campaign_id, user["id"], staff=False, lock=True)
        if campaign is None:
            raise Problem(404, "campaign-not-found", "Campaign not found")
        if campaign["status"] != "draft":
            raise Problem(409, "campaign-not-draft", f"Only a draft can be published, this one is {campaign['status']}")

        op = await operations.insert(conn, f"op-{uuid.uuid4().hex}", user["id"], campaign_id)
        await events.domain_event(
            conn,
            "campaign.publication.requested",
            campaign_id,
            {
                "operation_id": op["id"],
                "title": campaign["title"],
                "version": campaign["version"],
            },
        )
        answer = idempotency.Stored(202, to_model(op).model_dump(mode="json"), f"/v1/operations/{op['id']}")
        await idempotency.finish(conn, user["id"], key, "publish", body_hash, answer)
    return answer


async def get(user: dict, op_id: str) -> Operation:
    async with db.connection() as conn:
        row = await operations.get(conn, op_id, user["id"])
    if row is None:
        raise Problem(404, "operation-not-found", "Operation not found")
    return to_model(row)
