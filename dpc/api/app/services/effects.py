"""The effect receiver (DPC O3.1, O3.3): the ONLY place that changes the budget for DPC clicks.

One transaction: lock the effect key (click_id) -> a stored decision is returned as is (a retried
Ray task, a repeated delivery) -> otherwise apply the shared rule c29_shared.budget.charge_click
(or the test copy for test-* campaigns, O1.4) -> record the decision in click_effect.
"""

from c29_shared.budget import ChargeRejected, charge_click
from c29_shared.dpc_models import EffectDecision, EffectRequest

from .. import config, db
from ..jsonlog import log
from ..repositories import budget, effects


async def apply(req: EffectRequest) -> EffectDecision:
    async with db.connection() as conn, conn.transaction():
        await effects.lock_click(conn, req.click_id)
        stored = await effects.get(conn, req.click_id)
        if stored is not None:
            log("effect.repeat", click_id=req.click_id, decision=stored["decision"])
            return EffectDecision(
                click_id=req.click_id, decision=stored["decision"], reason=stored["reason"], repeated=True
            )

        reason = await _decide(conn, req)
        decision = "rejected" if reason else "charged"
        await effects.insert(conn, req.click_id, req.campaign_id, decision, reason)
    return EffectDecision(click_id=req.click_id, decision=decision, reason=reason, repeated=False)


async def _decide(conn, req: EffectRequest) -> str | None:
    """None = charged, otherwise the reason of the refusal."""
    if req.fraud:
        return "fraud-suspected"
    if req.campaign_id.startswith("test-"):
        if config.RESOURCE_MODE == "unprotected":
            return await budget.test_charge_unprotected(conn, req.click_id, req.campaign_id, req.cost_minor)
        return await budget.test_charge_locked(conn, req.click_id, req.campaign_id, req.cost_minor)
    try:
        await charge_click(conn, req.click_id, req.campaign_id, "dpc", amount_minor=req.cost_minor)
    except ChargeRejected as refusal:
        return refusal.reason
    return None
