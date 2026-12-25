"""DPC ЛР6: owner of the "spend pace regulator" role and the fenced pace record.

Fencing lives in the RESOURCE, not in the coordinator: every write of the pace carries the
generation of its writer (the create_revision of the role key in etcd), and the api checks it in
the SAME transaction that changes the pace and writes the history row. Only the newest registered
generation is accepted; an older one (a paused former owner) or an unregistered one is rejected.
FENCING=off turns the check off to show the violation: two regulators both raise the pace."""

import base64

import httpx
from c29_shared.dpc_models import (
    Coordinator,
    GenerationRegistration,
    History,
    HistoryCheck,
    HistoryRow,
    Pace,
    PaceWrite,
)

from .. import config, db
from ..jsonlog import log
from ..problems import Problem
from ..repositories import pace


def _b64(text: str) -> str:
    return base64.b64encode(text.encode()).decode()


async def coordinator() -> Coordinator:
    owner = generation = ttl = None
    try:
        async with httpx.AsyncClient(base_url=config.ETCD_URL, timeout=2) as http:
            kvs = (await http.post("/v3/kv/range", json={"key": _b64(config.ROLE_KEY)})).json().get("kvs", [])
            if kvs:
                owner = base64.b64decode(kvs[0]["value"]).decode()
                generation = int(kvs[0]["create_revision"])
                if lease := kvs[0].get("lease"):
                    ttl = int((await http.post("/v3/lease/timetolive", json={"ID": lease})).json().get("TTL", 0))
    except httpx.HTTPError:
        log("etcd.unreachable")
    async with db.connection() as conn:
        registered = await pace.current_generation(conn)
    return Coordinator(owner=owner, generation=generation, registered_generation=registered, lease_ttl_s=ttl)


async def register(req: GenerationRegistration) -> GenerationRegistration:
    async with db.connection() as conn, conn.transaction():
        await pace.lock_resource(conn)
        current = await pace.current_generation(conn)
        if current is not None and req.generation < current:
            raise Problem(409, "stale-generation", f"Generation {current} is already registered")
        await pace.register(conn, req.owner, req.generation)
    log("generation.registered", owner=req.owner, generation=req.generation)
    return req


async def write(req: PaceWrite) -> Pace:
    async with db.connection() as conn, conn.transaction():
        await pace.lock_resource(conn)
        current = await pace.current_generation(conn)
        accepted = not config.FENCING or (current is not None and req.generation == current)
        if accepted:
            row = await pace.apply_delta(conn, req.campaign_id, req.delta, req.generation)
            reason, value = None, row["impressions_per_hour"]
        else:
            reason = "unregistered-generation" if current is None or req.generation > current else "stale-generation"
            value = await pace.value(conn, req.campaign_id)
        await pace.record(conn, req.campaign_id, value, req.owner, req.generation, accepted, reason)
    if not accepted:
        log("pace.rejected", owner=req.owner, generation=req.generation, current=current)
        raise Problem(
            409,
            reason,
            "The write of an old or unregistered generation is rejected",
            detail=f"current generation is {current}",
        )
    return Pace(campaign_id=req.campaign_id, impressions_per_hour=value, generation=req.generation)


async def history(limit: int = 500) -> History:
    async with db.connection() as conn:
        writes, generations = await pace.history(conn, limit)
    return History(
        writes=[HistoryRow(**w) for w in writes], generations=[GenerationRegistration(**g) for g in generations]
    )


async def check() -> HistoryCheck:
    async with db.connection() as conn:
        row = await pace.check(conn)
    return HistoryCheck(ok=row["stale_accepted"] == 0, **row)
