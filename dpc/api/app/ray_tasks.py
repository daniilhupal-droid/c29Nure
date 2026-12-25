"""Ray execution of accepted clicks (DPC ЛР3). This image runs api, ray-head and ray-worker,
so the workers import this very module.

The Ray task does the slow fraud check and hands the verdict to the effect receiver of the api
(POST /internal/effects); the receiver alone changes the budget. The effect key is click_id - the
same in every retry of the task. If the worker process dies (a node failure or the controlled
fault after_effect_before_ack), Ray runs the task again (max_retries) and the receiver returns
the decision it stored the first time: one click, one charge.
"""

import asyncio

import httpx
import ray
from c29_shared.dpc_models import EffectDecision

from . import config
from .faults import fault
from .services import fraud

_connected = False


def connect() -> None:
    global _connected
    if not _connected:
        ray.init(address=None if config.RAY_ADDRESS == "local" else config.RAY_ADDRESS, log_to_driver=False)
        _connected = True


@ray.remote(max_retries=3, retry_exceptions=[httpx.TransportError])
def process_click(click: dict, api_url: str, token: str) -> dict:
    is_fraud = fraud.check_blocking(click["click_id"])
    reply = httpx.post(
        f"{api_url}/internal/effects",
        json={**click, "fraud": is_fraud},
        headers={"Authorization": f"Bearer {token}"},
        timeout=10,
    )
    reply.raise_for_status()
    fault("after_effect_before_ack")  # O3.4: the effect is stored, Ray has not got the result yet
    return reply.json()


async def run(click: dict) -> EffectDecision:
    ref = process_click.remote(click, config.API_URL, config.API_TOKEN)
    return EffectDecision(**await asyncio.to_thread(ray.get, ref))
