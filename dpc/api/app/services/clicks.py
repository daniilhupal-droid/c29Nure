"""Partner-network clicks: bounded queue + worker pool (DPC ЛР1), Ray execution (ЛР3).

Accepting (POST /v1/clicks) only records the request and puts it into an asyncio.Queue with
maxsize=QUEUE_CAPACITY; a full queue answers 429 at once. Workers sleep in `await queue.get()`
while the queue is empty - asyncio.Queue wakes exactly one waiting worker per new item (a
condition variable inside), no polling. Each worker: fraud check (slow call, outside any
transaction and any lock) -> effect receiver (short transaction) -> final state.
"""

import asyncio
import hashlib
import json
import time
import uuid
from dataclasses import dataclass

from c29_shared.dpc_models import ClickCreate, ClickRequest, EffectRequest

from .. import config, db, metrics
from ..jsonlog import log
from ..problems import Problem
from ..repositories import clicks
from . import effects, fraud


@dataclass
class Item:
    request_id: str
    click: dict


class ClickQueue:
    def __init__(self, capacity: int) -> None:
        self.queue: asyncio.Queue[Item] = asyncio.Queue(maxsize=capacity)
        self.capacity = capacity
        self.reserved = 0  # places promised to requests that are still writing their row
        self.in_flight = 0
        self.rejected = 0
        self.tasks: list[asyncio.Task] = []
        self.draining = False

    def try_reserve(self) -> bool:
        """One event loop, no threads: the check and the reservation cannot be interleaved."""
        if self.queue.qsize() + self.reserved >= self.capacity:
            self.rejected += 1
            return False
        self.reserved += 1
        return True

    def put(self, item: Item) -> None:
        self.reserved -= 1
        self.queue.put_nowait(item)

    def release(self) -> None:
        self.reserved -= 1

    def idle(self) -> bool:
        return self.queue.qsize() == 0 and self.in_flight == 0 and self.reserved == 0

    async def worker(self) -> None:
        while True:
            item = await self.queue.get()
            self.in_flight += 1
            try:
                await process(item)
            finally:
                self.in_flight -= 1
                self.queue.task_done()

    def start(self, workers: int) -> None:
        self.tasks = [asyncio.create_task(self.worker()) for _ in range(workers)]

    async def stop(self) -> None:
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)


QUEUE = ClickQueue(config.QUEUE_CAPACITY)


def consumers() -> int:
    """ЛР1: WORKERS workers. ЛР3: as many consumers as IN_FLIGHT_LIMIT, so at most that many
    Ray tasks are submitted and the rest waits in the bounded queue (O3.2)."""
    return config.IN_FLIGHT_LIMIT if config.EXECUTION == "ray" else config.WORKERS


def _model(row: dict) -> ClickRequest:
    return ClickRequest(**{key: row[key] for key in ClickRequest.model_fields})


def _hash(body: ClickCreate) -> str:
    return hashlib.sha256(json.dumps(body.model_dump(), sort_keys=True).encode()).hexdigest()


async def submit(body: ClickCreate, key: str | None) -> tuple[ClickRequest, bool]:
    """Returns (request, created). A repeat (same click_id or same Idempotency-Key with the same
    body) gets the request accepted first - also when two duplicates arrive together (Д3.3)."""
    if QUEUE.draining:
        raise Problem(503, "shutting-down", "The service is shutting down", headers={"Retry-After": "5"})
    # a full queue answers at once, before any database work: the refusal must stay cheap
    if not QUEUE.try_reserve():
        raise Problem(429, "queue-full", "The queue is full, try later", headers={"Retry-After": "1"})
    body_hash = _hash(body)
    try:
        async with db.connection() as conn:
            existing = await clicks.find_existing(conn, body.click_id, key)
            if existing is None:
                async with conn.transaction():
                    row = await clicks.insert(conn, f"rq-{uuid.uuid4().hex}", body.model_dump(), key, body_hash)
                # None: a concurrent duplicate won the race on the UNIQUE constraint
                existing = await clicks.find_existing(conn, body.click_id, key) if row is None else None
    except BaseException:
        QUEUE.release()
        raise
    if existing is not None:
        QUEUE.release()
        return _same_request(existing, body_hash), False
    metrics.stage_arrived(row["id"])
    QUEUE.put(Item(row["id"], body.model_dump()))
    return _model(row), True


def _same_request(row: dict, body_hash: str) -> ClickRequest:
    if row["request_hash"] != body_hash:
        raise Problem(409, "idempotency-conflict", "This click_id or Idempotency-Key was used with another body")
    return _model(row)


async def get(request_id: str) -> ClickRequest:
    async with db.connection() as conn:
        row = await clicks.get(conn, request_id)
    if row is None:
        raise Problem(404, "click-not-found", "Click request not found")
    if row["state"] in ("done", "rejected", "failed"):
        metrics.stage_delivered(request_id)
    return _model(row)


async def process(item: Item) -> None:
    started = time.monotonic()
    metrics.stage_started(item.request_id)
    try:
        async with db.connection() as conn:
            await clicks.set_state(conn, item.request_id, "processing")
        if config.EXECUTION == "ray":
            from .. import ray_tasks  # imported only in Ray mode

            decision = await ray_tasks.run(item.click)
        else:
            is_fraud = await fraud.check(item.click["click_id"])
            decision = await effects.apply(EffectRequest(**item.click, fraud=is_fraud))
        state, reason = ("done", None) if decision.decision == "charged" else ("rejected", decision.reason)
    except Exception as exc:  # noqa: BLE001 - a processing error is the final state "failed"
        state, reason = "failed", type(exc).__name__
        log("click.failed", request_id=item.request_id, error=type(exc).__name__, detail=str(exc)[:200])
    async with db.connection() as conn:
        await clicks.set_state(conn, item.request_id, state, reason)
    metrics.stage_finished(item.request_id)
    log(
        "click.finished",
        request_id=item.request_id,
        state=state,
        reason=reason,
        ms=round((time.monotonic() - started) * 1000, 1),
    )


async def mark_unfinished() -> None:
    async with db.connection() as conn, conn.transaction():
        rows = await clicks.unfinished(conn)
    if rows:
        log("clicks.unfinished_marked_failed", count=len(rows))
