"""Request id, one JSON log line per request and the request metrics.

/health and /metrics are not counted in the latencies: under load they would hide the
latency of the real requests (they are still logged).

A plain ASGI middleware (not BaseHTTPMiddleware): it adds no extra task and no body streaming
per request, so under overload (O1.2) the event loop answers /health quickly.
"""

import re
import time
import uuid

from fastapi import FastAPI, Request
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from . import config, metrics, problems
from .jsonlog import log

_SANE_ID = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
_SERVICE = {"/health", "/metrics", "/metrics/prom"}


class Observe:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        incoming = ""
        for name, value in scope.get("headers", []):
            if name == b"x-request-id":
                incoming = value.decode("latin-1")
                break
        request_id = incoming if _SANE_ID.match(incoming) else str(uuid.uuid4())
        scope.setdefault("state", {})["request_id"] = request_id
        extra = [(b"x-request-id", request_id.encode()), (b"x-instance", config.INSTANCE.encode())]

        started = time.perf_counter()
        status = 500
        response_started = False
        metrics.request_started()

        async def send_wrapper(message: Message) -> None:
            nonlocal status, response_started
            if message["type"] == "http.response.start":
                response_started = True
                status = message["status"]
                message["headers"] = [*message.get("headers", []), *extra]
            await send(message)

        try:
            try:
                await self.app(scope, receive, send_wrapper)
            except Exception as exc:  # noqa: BLE001 - the answer is built here, so it gets the headers above
                if response_started:
                    raise
                await problems.crash(Request(scope), exc)(scope, receive, send_wrapper)
        finally:
            elapsed_ms = (time.perf_counter() - started) * 1000
            route = getattr(scope.get("route"), "path", "unmatched")
            metrics.request_finished(status, elapsed_ms, count_latency=route not in _SERVICE)
            log(
                "http.request",
                request_id=request_id,
                method=scope["method"],
                route=route,
                status=status,
                duration_ms=round(elapsed_ms, 1),
            )


def install(app: FastAPI) -> None:
    app.add_middleware(Observe)
