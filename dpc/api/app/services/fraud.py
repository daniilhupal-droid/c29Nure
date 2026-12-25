"""The slow call of the card: fraud check of a click, 50-300 ms (an external anti-fraud service).

The verdict depends only on click_id (about 5 % are fraud), so a retried Ray task gets the same
answer. The async version is used by the local worker pool, the blocking one by Ray tasks."""

import asyncio
import hashlib
import random
import time


def is_fraud(click_id: str) -> bool:
    return hashlib.sha256(click_id.encode()).digest()[0] < 13  # 13/256 ~ 5 %


def _delay_s() -> float:
    return random.uniform(0.05, 0.30)


async def check(click_id: str) -> bool:
    await asyncio.sleep(_delay_s())  # waits without blocking the event loop: accepting goes on
    return is_fraud(click_id)


def check_blocking(click_id: str) -> bool:
    time.sleep(_delay_s())
    return is_fraud(click_id)
