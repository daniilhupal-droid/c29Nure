"""Event handler (O4.3), a separate process: `python -m app.worker` (consumer group "worker").

Reads domain-events; for "campaign.publication.requested" it calls the advertising network
(external simulator) and records the result. Other event types are not its business and are
acknowledged without work. The offset is committed only after the handler returned.
"""

import asyncio
import json

import httpx
from aiokafka.structs import ConsumerRecord

from . import background, broker, config, db
from .jsonlog import log
from .services import publishing


async def main(stop: asyncio.Event) -> None:
    await db.open_pool(size=2)
    async with httpx.AsyncClient(base_url=config.EXTERNAL_URL, timeout=config.EXTERNAL_TIMEOUT_S) as http:

        async def handle(record: ConsumerRecord) -> None:
            event = json.loads(record.value)
            if event.get("type") == publishing.REQUESTED:
                await publishing.handle_requested(event, http, stop)

        while not stop.is_set():
            try:
                await broker.consume(config.DOMAIN_TOPIC, config.GROUP_ID, handle, stop)
            except publishing.Stopping:
                break
            except Exception as exc:  # noqa: BLE001 - restart the consumer: the message comes again
                log("worker.error", error=type(exc).__name__, detail=str(exc)[:200])
                await asyncio.sleep(2)
    await db.close_pool()


if __name__ == "__main__":
    background.run(main)
