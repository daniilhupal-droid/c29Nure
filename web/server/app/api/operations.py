from typing import Annotated

from c29_shared.web_models import Operation
from fastapi import APIRouter, Depends, Response

from ..services import publications
from .deps import current_user

router = APIRouter(prefix="/v1/operations", tags=["operations"])
User = Annotated[dict, Depends(current_user)]


@router.get("/{op_id}")
async def get_operation(user: User, op_id: str, response: Response) -> Operation:
    op = await publications.get(user, op_id)
    if op.status in ("pending", "running"):
        response.headers["Retry-After"] = "2"  # O4.5: the client polls no more often than this
    return op
