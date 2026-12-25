"""GET /health and GET /ready (O1.6, O6.3)."""

from fastapi import APIRouter
from fastapi.responses import JSONResponse

from .. import config, db, lifecycle

router = APIRouter(tags=["service"])


@router.get("/health")
async def health() -> dict[str, str]:
    """Liveness: the process answers. No database call, so it stays fast under load."""
    return {"status": "ok", "instance": config.INSTANCE}


@router.get("/ready")
async def ready() -> JSONResponse:
    """Readiness: 503 while shutting down (after SIGTERM) or when the database is unreachable."""
    if lifecycle.is_draining():
        return JSONResponse(
            {"status": "draining", "instance": config.INSTANCE}, status_code=503, headers={"Retry-After": "1"}
        )
    if not await db.ping():
        return JSONResponse({"status": "database unavailable"}, status_code=503, headers={"Retry-After": "1"})
    return JSONResponse({"status": "ready", "instance": config.INSTANCE})
