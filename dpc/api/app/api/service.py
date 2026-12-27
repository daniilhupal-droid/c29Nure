"""GET /health, /metrics, /metrics/prom - open, without the token."""

from fastapi import APIRouter
from fastapi.responses import PlainTextResponse

from .. import config, metrics

router = APIRouter()


@router.get("/health", response_model_exclude_none=True)
async def health() -> dict[str, str]:
    """Liveness without the database: O1.2 measures its p95 while the queue is full."""
    return {"status": "ok", "instance": config.INSTANCE}


@router.get("/metrics", response_model_exclude_none=True)
async def get_metrics() -> dict[str, object]:
    return metrics.snapshot()


@router.get("/metrics/prom", response_model_exclude_none=True)
async def get_metrics_prometheus() -> PlainTextResponse:
    return PlainTextResponse(metrics.prometheus(), media_type="text/plain; version=0.0.4")
