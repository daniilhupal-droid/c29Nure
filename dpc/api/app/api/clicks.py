from typing import Annotated

from c29_shared.dpc_models import CampaignBudget, ClickCreate, ClickRequest, EffectDecision, EffectRequest
from fastapi import APIRouter, Depends, Header
from fastapi.responses import JSONResponse

from .. import auth, db
from ..problems import Problem
from ..repositories import budget
from ..services import clicks, effects

router = APIRouter(dependencies=[Depends(auth.require_token)])


@router.post("/v1/clicks", status_code=202, response_model=ClickRequest, response_model_exclude_none=True)
async def submit_click(body: ClickCreate, idempotency_key: Annotated[str | None, Header(min_length=8, max_length=128)] = None) -> JSONResponse:
    request, _created = await clicks.submit(body, idempotency_key)
    return JSONResponse(
        request.model_dump(mode="json"), status_code=202, headers={"Location": f"/v1/clicks/{request.id}"}
    )


@router.get("/v1/clicks/{request_id}", response_model_exclude_none=True)
async def get_click(request_id: str) -> ClickRequest:
    return await clicks.get(request_id)


@router.get("/v1/campaign-budget/{campaign_id}", response_model_exclude_none=True)
async def get_budget(campaign_id: str) -> CampaignBudget:
    async with db.connection() as conn:
        row = await budget.state(conn, campaign_id)
    if row is None:
        raise Problem(404, "campaign-not-found", "Campaign not found")
    ok = row["spent_minor"] == row["charged_minor"] and row["spent_minor"] <= row["budget_minor"]
    return CampaignBudget(**row, invariant_ok=ok)


@router.post("/internal/effects", response_model_exclude_none=True)
async def apply_effect(body: EffectRequest) -> EffectDecision:
    return await effects.apply(body)
