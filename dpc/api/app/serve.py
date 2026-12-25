"""Start the api with graceful shutdown of the queue (Д1.4): `python -m app.serve`.

On SIGTERM: new clicks get 503 at once (Retry-After), the requests already accepted - in the
queue and in processing - are finished, then the server stops. Compose gives it 120 s
(stop_grace_period); after DRAIN_TIMEOUT_S it stops anyway. The log shows drain.started,
drain.done with the numbers. A second signal stops at once."""

import os
import threading
import time

import uvicorn

from . import config
from .jsonlog import log
from .services.clicks import QUEUE


class Server(uvicorn.Server):
    def handle_exit(self, sig: int, frame) -> None:  # noqa: ANN001 - signature of uvicorn
        if QUEUE.draining:
            super().handle_exit(sig, frame)
            return
        QUEUE.draining = True
        log("drain.started", queued=QUEUE.queue.qsize(), in_flight=QUEUE.in_flight)
        threading.Thread(target=self._drain, args=(sig, frame), daemon=True).start()

    def _drain(self, sig: int, frame) -> None:  # noqa: ANN001
        started = time.monotonic()
        while not QUEUE.idle() and time.monotonic() - started < config.DRAIN_TIMEOUT_S:
            time.sleep(0.2)
        log(
            "drain.done",
            idle=QUEUE.idle(),
            seconds=round(time.monotonic() - started, 1),
            queued=QUEUE.queue.qsize(),
            in_flight=QUEUE.in_flight,
        )
        super().handle_exit(sig, frame)


def main() -> None:
    Server(
        uvicorn.Config(
            "app.main:app",
            host="0.0.0.0",
            port=int(os.environ.get("PORT", "8000")),
            access_log=False,
            timeout_graceful_shutdown=10,
        )
    ).run()


if __name__ == "__main__":
    main()
