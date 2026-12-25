from typing import Annotated

from c29_shared.web_models import Charge, ChargeCreate
from fastapi import APIRouter, Depends, Header
from fastapi.responses import JSONResponse

from ..services import charges, idempotency
from .deps import current_user

router = APIRouter(prefix="/v1/charges", tags=["charges"])
User = Annotated[dict, Depends(current_user)]


@router.post("", status_code=201, response_model=Charge)
async def charge_click(
    user: User, body: ChargeCreate, idempotency_key: Annotated[str | None, Header()] = None
) -> JSONResponse:
    stored = await charges.charge(user, idempotency.check_key(idempotency_key), body)
    return JSONResponse(stored.body, status_code=stored.code, headers={"Location": stored.location})


@router.get("/{click_id}")
async def get_charge(user: User, click_id: str) -> Charge:
    return await charges.get(user, click_id)
