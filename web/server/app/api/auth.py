from typing import Annotated

from c29_shared.web_models import LoginRequest, LoginResponse, Me
from fastapi import APIRouter, Depends, Response

from ..services import auth
from .deps import current_user

router = APIRouter(prefix="/v1", tags=["auth"])
User = Annotated[dict, Depends(current_user)]


@router.post("/auth/login")
async def login(body: LoginRequest) -> LoginResponse:
    token, expires_at = await auth.login(body.login, body.password.get_secret_value())
    return LoginResponse(access_token=token, token_type="Bearer", expires_at=expires_at)


@router.post("/auth/logout", status_code=204)
async def logout(user: User) -> Response:
    await auth.logout(user)
    return Response(status_code=204)


@router.get("/me")
async def me(user: User) -> Me:
    return Me(id=user["id"], login=user["login"], role=user["role"], tz=user["tz"])
