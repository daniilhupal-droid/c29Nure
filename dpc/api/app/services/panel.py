"""DPC ЛР5: the panel of finalized windows and the same windows computed as a batch (O5.5).

Batch = all events of the topic `impressions` read from the beginning, the same rules as the
stream job: duplicates by event_id are dropped, only kinds impression/click count, fixed windows
[start, start + 10 min) by event time (an event exactly on the boundary goes to the next window)."""

import asyncio
import json
from collections import defaultdict
from datetime import UTC, datetime

from aiokafka import AIOKafkaConsumer
from c29_shared.dpc_models import Panel, PanelWindow

from .. import config, db
from ..repositories import panel

WINDOW_MS = 10 * 60 * 1000


async def stream_windows() -> Panel:
    async with db.connection() as conn:
        rows = await panel.windows(conn)
    return Panel(windows=[PanelWindow(**row) for row in rows])


async def _read_topic() -> list[dict]:
    """Every event of the topic from offset 0 up to the end offsets taken at the start (no group)."""
    consumer = AIOKafkaConsumer(
        config.EVENTS_TOPIC,
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    try:
        for _ in range(50):  # partitions are assigned once the metadata arrives
            if consumer.assignment():
                break
            await asyncio.sleep(0.1)
        partitions = list(consumer.assignment())
        if not partitions:
            return []
        await consumer.seek_to_beginning(*partitions)
        ends = await consumer.end_offsets(partitions)
        events = []
        while any([await consumer.position(tp) < ends[tp] for tp in partitions]):
            batch = await consumer.getmany(timeout_ms=1000, max_records=5000)
            for records in batch.values():
                events.extend(json.loads(record.value) for record in records)
        return events
    finally:
        await consumer.stop()


async def batch_windows() -> Panel:
    events = await _read_topic()
    seen: set[str] = set()
    counts: dict[tuple[str, int], dict[str, int]] = defaultdict(lambda: {"impression": 0, "click": 0})
    for event in events:
        if event.get("kind") not in ("impression", "click") or event["event_id"] in seen:
            continue
        seen.add(event["event_id"])
        moment = datetime.fromisoformat(event["event_time"].replace("Z", "+00:00"))
        start = int(moment.timestamp() * 1000) // WINDOW_MS * WINDOW_MS
        counts[(event["campaign_id"], start)][event["kind"]] += 1

    def at(ms: int) -> datetime:
        return datetime.fromtimestamp(ms / 1000, tz=UTC)

    windows = [
        PanelWindow(
            campaign_id=campaign,
            window_start=at(start),
            window_end=at(start + WINDOW_MS),
            impressions=c["impression"],
            clicks=c["click"],
        )
        for (campaign, start), c in counts.items()
    ]
    windows.sort(key=lambda w: (w.window_start, w.campaign_id))
    return Panel(windows=windows, events=len(seen))
