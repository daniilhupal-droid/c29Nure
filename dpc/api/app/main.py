"""The `api` process of DPC: `python -m app.serve`.

Layers: api/ (HTTP) -> services/ (queue, receiver, computations, analytics, fencing) -> repositories/ (SQL).
The budget rule shared with Web is c29_shared.budget.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from . import config, db, metrics, middleware, problems
from .api import analytics, clicks, compute, coordination, service
from .jsonlog import log
from .services import clicks as click_queue


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool()
    await click_queue.mark_unfinished()
    if config.EXECUTION == "ray":
        from . import ray_tasks

        ray_tasks.connect()
    queue = click_queue.QUEUE
    queue.start(click_queue.consumers())
    metrics.gauge("queue_length", queue.queue.qsize)
    metrics.gauge("queue_capacity", lambda: queue.capacity)
    metrics.gauge("in_flight", lambda: queue.in_flight)
    metrics.gauge("rejected", lambda: queue.rejected)
    log(
        "api.started",
        execution=config.EXECUTION,
        workers=click_queue.consumers(),
        queue_capacity=config.QUEUE_CAPACITY,
        resource_mode=config.RESOURCE_MODE,
        fencing=config.FENCING,
    )
    yield
    await queue.stop()
    await db.close_pool()
    log("api.stopped")


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
middleware.install(app)
app.add_middleware(
    CORSMiddleware,
    allow_origins=[config.CLIENT_ORIGIN],
    allow_methods=["GET", "POST", "DELETE"],
    allow_headers=["Authorization", "Content-Type", "Idempotency-Key"],
    expose_headers=["Location", "Retry-After", "X-Request-ID"],
)
problems.install(app)
for module in (service, clicks, compute, analytics, coordination):
    app.include_router(module.router)
