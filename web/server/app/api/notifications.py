from typing import Annotated

from c29_shared.web_models import NotificationHead, NotificationPage, WsTicket
from fastapi import APIRouter, Depends, Query

from ..services import notifications
from .deps import current_user

router = APIRouter(prefix="/v1", tags=["notifications"])
User = Annotated[dict, Depends(current_user)]


@router.get("/me/notifications")
async def feed(
    user: User, after: Annotated[int, Query(ge=0)] = 0, limit: Annotated[int, Query(ge=1, le=50)] = 20
) -> NotificationPage:
    return await notifications.feed(user, after, limit)


@router.get("/me/notifications/head")
async def head(user: User) -> NotificationHead:
    return await notifications.head(user)


@router.post("/ws-tickets", status_code=201)
async def ws_ticket(user: User) -> WsTicket:
    return await notifications.new_ticket(user)
