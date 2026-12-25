"""Common dependencies of the routes: the current user from the Bearer token (O3.1)."""

from fastapi import Request

from ..problems import Problem
from ..services import auth


async def current_user(request: Request) -> dict:
    """Only the session token identifies the user; no header like X-User-Id is trusted."""
    scheme, _, token = request.headers.get("authorization", "").partition(" ")
    user = await auth.authenticate(token) if scheme.lower() == "bearer" and token else None
    if user is None:
        raise Problem(401, "unauthorized", "Login required", headers={"WWW-Authenticate": "Bearer"})
    return user
