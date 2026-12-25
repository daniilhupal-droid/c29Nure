"""Start an ASGI app with graceful shutdown (O6.3): `python -m app.serve app.main:app`.

On SIGTERM:
  1. the process starts draining: /ready answers 503 (gateways also close sockets with 1012);
  2. for DRAIN_S seconds requests are still served, so a load balancer that checks /ready moves away;
  3. uvicorn stops accepting connections and waits up to 20 s for the requests already started.
A second signal stops at once.
"""

import sys
import threading

import uvicorn

from . import config, lifecycle
from .jsonlog import log

_on_drain: list = []


def on_drain(callback) -> None:
    """Called once when draining starts (the gateway closes WebSocket connections)."""
    _on_drain.append(callback)


class Server(uvicorn.Server):
    def handle_exit(self, sig: int, frame) -> None:  # noqa: ANN001 - signature of uvicorn
        if lifecycle.is_draining():
            super().handle_exit(sig, frame)
            return
        lifecycle.start_draining()
        log("shutdown.signal", signal=sig, drain_s=config.DRAIN_S)
        for callback in _on_drain:
            callback()
        threading.Timer(config.DRAIN_S, super().handle_exit, args=(sig, frame)).start()


def main() -> None:
    target = sys.argv[1] if len(sys.argv) > 1 else "app.main:app"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 8000
    server = Server(
        uvicorn.Config(
            target, host="0.0.0.0", port=port, access_log=False, timeout_graceful_shutdown=20, ws_ping_interval=None
        )
    )
    server.run()


if __name__ == "__main__":
    main()
