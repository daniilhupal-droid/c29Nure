"""The API process (app-a, app-b): `python -m app.serve app.main:app`.

Layers: api/ (HTTP routes) -> services/ (rules, transactions, events) -> repositories/ (SQL).
The domain rule shared with DPC (charging a click) is c29_shared.budget.
"""

import asyncio
import contextlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from . import config, db, metrics, middleware, problems
from .api import auth, campaigns, charges, notifications, operations, service
from .jsonlog import log
from .repositories import idempotency


async def clean_idempotency_keys() -> None:
    """O2.2: expired keys are deleted in batches of 500, once a minute, by every instance."""
    while True:
        await asyncio.sleep(60)
        try:
            async with db.connection() as conn:
                deleted = await idempotency.delete_expired(conn, 500)
            if deleted:
                log("idempotency.cleaned", deleted=deleted)
        except Exception as exc:  # noqa: BLE001 - the cleanup must not stop the process
            log("idempotency.clean_error", error=type(exc).__name__)


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool()
    cleaner = asyncio.create_task(clean_idempotency_keys())
    log("app.started", daily_limit_enforced=config.DAILY_LIMIT_ENFORCED)
    yield
    cleaner.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await cleaner
    await db.close_pool()
    log("app.stopped")


# The contract is openapi.yaml, so the generated schema routes are off.
app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
middleware.install(app)
# O3.3: browser requests only from the client origin (no "*"); preflight OPTIONS is answered here
app.add_middleware(
    CORSMiddleware,
    allow_origins=[config.CLIENT_ORIGIN],
    allow_methods=["GET", "POST", "PATCH"],
    allow_headers=["Authorization", "Content-Type", "Idempotency-Key", "If-Match", "X-Request-ID"],
    expose_headers=["Location", "ETag", "Retry-After", "X-Request-ID", "X-Instance"],
    max_age=600,
)
problems.install(app)
for module in (service, auth, campaigns, charges, operations, notifications):
    app.include_router(module.router)
app.include_router(metrics.router)
