"""Campaigns of an advertiser: create, read, list with a cursor, change, cancel, pause.

States (card C29): draft -> active (publication, ЛР4) -> paused | finished; draft -> cancelled."""

import base64
import json
import uuid
from datetime import datetime

from c29_shared.web_models import Campaign, CampaignCreate, CampaignPage, CampaignUpdate

from .. import db
from ..problems import Problem
from ..repositories import campaigns
from . import events

FINAL = ("cancelled", "finished")


def to_model(row: dict) -> Campaign:
    return Campaign(**{key: row[key] for key in Campaign.model_fields})


def etag(version: int) -> str:
    return f'"{version}"'


def _not_found() -> Problem:
    return Problem(404, "campaign-not-found", "Campaign not found")


async def create(user: dict, body: CampaignCreate) -> Campaign:
    campaign_id = f"c-{uuid.uuid4().hex[:12]}"
    async with db.connection() as conn, conn.transaction():
        await campaigns.insert(conn, campaign_id, user["id"], body.model_dump())
        row = await campaigns.get(conn, campaign_id, user["id"], staff=False)
    return to_model(row)


async def get(user: dict, campaign_id: str) -> Campaign:
    async with db.connection() as conn:
        row = await campaigns.get(conn, campaign_id, user["id"], user["role"] == "staff")
    if row is None:
        raise _not_found()
    return to_model(row)


# --- list with an opaque cursor (O1.5) ---------------------------------------------------------


def encode_cursor(row: dict) -> str:
    raw = json.dumps([row["created_at"].isoformat(), row["id"]]).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, str]:
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        created_at, campaign_id = json.loads(raw)
        return datetime.fromisoformat(created_at), str(campaign_id)
    except (ValueError, TypeError) as exc:
        raise Problem(400, "invalid-cursor", "The cursor is not valid") from exc


async def page(user: dict, cursor: str | None, limit: int) -> CampaignPage:
    after = decode_cursor(cursor) if cursor else None
    async with db.connection() as conn:
        rows = await campaigns.page(conn, user["id"], user["role"] == "staff", limit + 1, after)
    more = len(rows) > limit
    rows = rows[:limit]
    return CampaignPage(items=[to_model(r) for r in rows], next_cursor=encode_cursor(rows[-1]) if more else None)


# --- changes ------------------------------------------------------------------------------------


def parse_if_match(value: str | None) -> int:
    if value is None:
        raise Problem(428, "precondition-required", "If-Match header with the campaign ETag is required")
    try:
        return int(value.strip().removeprefix("W/").strip('"'))
    except ValueError as exc:
        raise Problem(412, "precondition-failed", "If-Match does not match the current version") from exc


async def update(user: dict, campaign_id: str, if_match: str | None, body: CampaignUpdate) -> Campaign:
    """Д2.4: the version in If-Match must be the current one (412 otherwise, 428 without it).
    Fields of the owner, state, version, budget are rejected by the model (extra=forbid -> 422)."""
    expected = parse_if_match(if_match)
    changes = body.model_dump(exclude_unset=True)
    async with db.connection() as conn, conn.transaction():
        row = await campaigns.get(conn, campaign_id, user["id"], staff=False, lock=True)
        if row is None:
            raise _not_found()
        if row["version"] != expected:
            raise Problem(
                412,
                "precondition-failed",
                "The campaign was changed by someone else",
                detail=f"current ETag is {etag(row['version'])}",
            )
        if row["status"] in FINAL:
            raise Problem(409, "campaign-closed", f"A {row['status']} campaign cannot be changed")
        if changes:
            await campaigns.update_fields(conn, campaign_id, changes)
        row = await campaigns.get(conn, campaign_id, user["id"], staff=False)
    return to_model(row)


async def cancel(user: dict, campaign_id: str) -> Campaign:
    """Д2.5: a repeated cancel finds the campaign already cancelled and returns it unchanged."""
    async with db.connection() as conn, conn.transaction():
        row = await campaigns.get(conn, campaign_id, user["id"], staff=False, lock=True)
        if row is None:
            raise _not_found()
        if row["status"] == "cancelled":
            return to_model(row)
        if not await campaigns.set_status(conn, campaign_id, "cancelled", allowed_from=("draft",)):
            raise Problem(409, "cannot-cancel", f"Only a draft can be cancelled, this one is {row['status']}")
        row = await campaigns.get(conn, campaign_id, user["id"], staff=False)
    return to_model(row)


async def pause(user: dict, campaign_id: str) -> Campaign:
    """Function of the moderator (role staff); others get 403 (O3.2)."""
    if user["role"] != "staff":
        raise Problem(403, "staff-only", "Only a moderator can pause a campaign")
    async with db.connection() as conn, conn.transaction():
        row = await campaigns.get(conn, campaign_id, user["id"], staff=True, lock=True)
        if row is None:
            raise _not_found()
        if row["status"] == "paused":
            return to_model(row)
        if not await campaigns.set_status(conn, campaign_id, "paused", allowed_from=("active",)):
            raise Problem(409, "cannot-pause", f"Only an active campaign can be paused, this one is {row['status']}")
        await events.notify(conn, row["user_id"], "campaign.paused", {"campaign_id": campaign_id})
        row = await campaigns.get(conn, campaign_id, user["id"], staff=True)
    return to_model(row)
