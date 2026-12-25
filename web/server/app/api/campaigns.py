from typing import Annotated

from c29_shared.web_models import Campaign, CampaignCreate, CampaignPage, CampaignUpdate, Operation
from fastapi import APIRouter, Body, Depends, Header, Query, Response
from fastapi.responses import JSONResponse

from ..services import campaigns, idempotency, publications
from .deps import current_user

router = APIRouter(prefix="/v1/campaigns", tags=["campaigns"])
User = Annotated[dict, Depends(current_user)]


@router.get("")
async def list_campaigns(
    user: User, cursor: str | None = None, limit: Annotated[int, Query(ge=1, le=50)] = 20
) -> CampaignPage:
    return await campaigns.page(user, cursor, limit)


@router.post("", status_code=201)
async def create_campaign(user: User, body: CampaignCreate, response: Response) -> Campaign:
    campaign = await campaigns.create(user, body)
    response.headers["Location"] = f"/v1/campaigns/{campaign.id}"
    response.headers["ETag"] = campaigns.etag(campaign.version)
    return campaign


@router.get("/{campaign_id}")
async def get_campaign(user: User, campaign_id: str, response: Response) -> Campaign:
    campaign = await campaigns.get(user, campaign_id)
    response.headers["ETag"] = campaigns.etag(campaign.version)
    return campaign


@router.patch("/{campaign_id}")
async def update_campaign(
    user: User,
    campaign_id: str,
    body: CampaignUpdate,
    response: Response,
    if_match: Annotated[str | None, Header()] = None,
) -> Campaign:
    campaign = await campaigns.update(user, campaign_id, if_match, body)
    response.headers["ETag"] = campaigns.etag(campaign.version)
    return campaign


@router.post("/{campaign_id}/cancel")
async def cancel_campaign(user: User, campaign_id: str) -> Campaign:
    return await campaigns.cancel(user, campaign_id)


@router.post("/{campaign_id}/pause")
async def pause_campaign(user: User, campaign_id: str) -> Campaign:
    return await campaigns.pause(user, campaign_id)


@router.post("/{campaign_id}/publications", status_code=202, response_model=Operation)
async def publish_campaign(
    user: User,
    campaign_id: str,
    idempotency_key: Annotated[str | None, Header()] = None,
    _body: Annotated[dict | None, Body()] = None,
) -> JSONResponse:
    stored = await publications.request(user, idempotency.check_key(idempotency_key), campaign_id)
    headers = {"Location": stored.location, "Retry-After": "2"}
    return JSONResponse(stored.body, status_code=stored.code, headers=headers)
