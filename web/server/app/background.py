"""Common start of the background processes (publisher, worker): log, run, stop on SIGTERM.

On SIGTERM the `stop` event is set: the process finishes the message it is handling (its
transaction commits, then the offset), and exits (O6.3)."""

import asyncio
import signal
from collections.abc import Awaitable, Callable

from .jsonlog import log


def run(main: Callable[[asyncio.Event], Awaitable[None]]) -> None:
    async def wrapper() -> None:
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, lambda s=sig: (log("shutdown.signal", signal=s.name), stop.set()))

        log("process.started")
        await main(stop)
        log("process.stopped")

    asyncio.run(wrapper())
