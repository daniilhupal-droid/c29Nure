"""Outbox publisher (O4.2), a separate process: `python -m app.publisher`.

Loop: in one transaction lock a batch of unpublished outbox rows (FOR UPDATE SKIP LOCKED, so
several publishers never take the same rows), send each to Kafka and wait for the broker's
acknowledgement (acks=all), then mark the rows published and commit. A crash before the commit
means the rows are sent again with the SAME event id - consumers skip repeats (at-least-once).
"""

import asyncio

from . import background, broker, db
from .faults import fault
from .jsonlog import log
from .repositories import outbox

BATCH = 100


async def publish_batch(producer) -> int:
    async with db.connection() as conn, conn.transaction():
        rows = await outbox.lock_pending(conn, BATCH)
        for row in rows:
            fault("publisher_before_send")  # O4.4: the change is committed, the event not sent yet
            await broker.send(producer, row["topic"], row["key"], row["payload"])
        if rows:
            await outbox.mark_published(conn, [row["id"] for row in rows])
    return len(rows)


async def main(stop: asyncio.Event) -> None:
    await db.open_pool(size=2)
    producer = None
    while not stop.is_set():
        try:
            producer = producer or await broker.start_producer()
            sent = await publish_batch(producer)
            if sent:
                log("outbox.published", count=sent)
            else:
                await asyncio.sleep(0.2)
        except Exception as exc:  # noqa: BLE001 - broker or database down: wait and try again
            log("outbox.error", error=type(exc).__name__, detail=str(exc)[:200])
            await asyncio.sleep(2)
    if producer is not None:
        await producer.stop()
    await db.close_pool()


if __name__ == "__main__":
    background.run(main)
