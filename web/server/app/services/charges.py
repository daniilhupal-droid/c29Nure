"""Main operation of Web (O1.4, O2.1, O2.2): charge the price of a site click from the budget.

One transaction: idempotency key -> owner check -> shared rule c29_shared.budget.charge_click
(click_id once, conditional UPDATE of the budget) -> live notification, outbox events -> key saved.
"""

from c29_shared.budget import ChargeRejected, charge_click
from c29_shared.web_models import Charge, ChargeCreate

from .. import config, db
from ..faults import fault
from ..problems import Problem
from ..repositories import campaigns, charges
from . import events, idempotency

_REFUSALS = {
    "campaign-not-found": (404, "Campaign not found"),
    "campaign-not-active": (409, "The campaign is not active"),
    "already-charged": (409, "This click was already charged"),
    "budget-exhausted": (409, "The budget cannot pay this click"),
    "daily-limit-reached": (409, "The daily limit of the campaign cannot pay this click"),
}


async def charge(user: dict, key: str, body: ChargeCreate) -> idempotency.Stored:
    body_hash = idempotency.request_hash("charge", body.model_dump())
    async with db.connection() as conn:
        async with conn.transaction():
            stored = await idempotency.begin(conn, user["id"], key, "charge", body_hash)
            if stored is not None:
                return stored

            # O3.2: a foreign campaign is "not found", the same answer as a missing one
            if await campaigns.get(conn, body.campaign_id, user["id"], user["role"] == "staff") is None:
                raise Problem(404, "campaign-not-found", "Campaign not found")
            try:
                result = await charge_click(
                    conn, body.click_id, body.campaign_id, "web", daily_limit_enforced=config.DAILY_LIMIT_ENFORCED
                )
            except ChargeRejected as refusal:
                status, title = _REFUSALS[refusal.reason]
                raise Problem(status, refusal.reason, title) from None

            charge_model = Charge(
                click_id=result.click_id,
                campaign_id=result.campaign_id,
                amount_minor=result.amount_minor,
                currency=result.currency,
                channel=result.channel,
                charged_at=result.charged_at,
                spent_minor=result.spent_minor,
                budget_minor=result.budget_minor,
            )
            await _announce(conn, result)
            answer = idempotency.Stored(201, charge_model.model_dump(mode="json"), f"/v1/charges/{result.click_id}")
            await idempotency.finish(conn, user["id"], key, "charge", body_hash, answer)

    # O2.3: the change and the key are committed, the answer is not sent yet
    fault("after_commit_before_response")
    return answer


async def _announce(conn, result) -> None:
    """Card C29 events and live notifications ("витрати наживо", "бюджет вичерпано")."""
    data = {
        "click_id": result.click_id,
        "amount_minor": result.amount_minor,
        "spent_minor": result.spent_minor,
        "budget_minor": result.budget_minor,
    }
    await events.domain_event(conn, "click.charged", result.campaign_id, data)
    await events.notify(conn, result.owner_id, "spend.updated", {"campaign_id": result.campaign_id, **data})
    if result.exhausted:
        await events.domain_event(conn, "budget.exhausted", result.campaign_id, data)
        await events.notify(conn, result.owner_id, "budget.exhausted", {"campaign_id": result.campaign_id, **data})


async def get(user: dict, click_id: str) -> Charge:
    async with db.connection() as conn:
        row = await charges.get(conn, click_id, user["id"], user["role"] == "staff")
    if row is None:
        raise Problem(404, "charge-not-found", "Charge not found")
    return Charge(**row)
