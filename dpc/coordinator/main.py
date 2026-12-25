"""Coordinator of the "spend pace regulator" role (DPC ЛР6), services coordinator-a and coordinator-b.

1. lease with TTL = LEASE_TTL_S (5 s);
2. one etcd transaction: create the role key with this lease only if it does not exist
   (compare CREATE revision == 0) - at most one owner;
3. generation = create_revision of the role key (grows with every new owner, set by etcd);
   the new owner first REGISTERS it on the resource (POST /internal/pace/generations);
4. while owning: every WRITE_EVERY_S raise the impression pace of the campaign (POST /internal/pace
   with the generation), every second renew the lease. A write goes BEFORE the lease check of its
   turn on purpose: a process frozen by `docker compose pause` wakes up in the middle of its work
   and sends one write with its old generation - the resource must reject it (fencing, O6.3);
5. the lease is lost (keepalive TTL 0) or the resource rejected a write -> stop writing at once,
   go back to waiting; without the role poll the key every second and try again when it is gone.
"""

import json
import os
import signal
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime

from etcd import Etcd, b64

INSTANCE = os.environ.get("INSTANCE", "coordinator")
ETCD_URL = os.environ.get("ETCD_URL", "http://localhost:2379")
API_URL = os.environ.get("API_URL", "http://localhost:8000")
API_TOKEN = os.environ.get("API_TOKEN", "dev-token")
LEASE_TTL_S = int(os.environ.get("LEASE_TTL_S", "5"))
ROLE_KEY = os.environ.get("ROLE_KEY", "/c29/roles/pace-regulator")
CAMPAIGN = os.environ.get("PACE_CAMPAIGN", "c-dpc")
STEP = int(os.environ.get("PACE_STEP", "100"))  # impressions/hour added by every write
WRITE_EVERY_S = float(os.environ.get("WRITE_EVERY_S", "2"))

stop = threading.Event()


def log(event: str, **fields: object) -> None:
    line = {"time": datetime.now(UTC).isoformat(timespec="milliseconds"), "instance": INSTANCE, "event": event}
    sys.stdout.write(json.dumps({**line, **fields}, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def api(path: str, body: dict) -> tuple[int, dict]:
    request = urllib.request.Request(
        API_URL + path,
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {API_TOKEN}"},
    )
    try:
        with urllib.request.urlopen(request, timeout=5) as reply:
            return reply.status, json.loads(reply.read() or b"{}")
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read() or b"{}")


def try_acquire(client: Etcd) -> tuple[str, int] | None:
    lease = client.grant(LEASE_TTL_S)
    reply = client.txn(
        compare=[{"key": b64(ROLE_KEY), "target": "CREATE", "create_revision": "0", "result": "EQUAL"}],
        success=[{"request_put": {"key": b64(ROLE_KEY), "value": b64(INSTANCE), "lease": lease}}],
    )
    if not reply.get("succeeded"):
        client.revoke(lease)
        return None
    role = client.get(ROLE_KEY)
    return lease, role["create_revision"]


def own(client: Etcd, lease: str, generation: int) -> None:
    status, body = api("/internal/pace/generations", {"owner": INSTANCE, "generation": generation})
    if status != 200:
        log("role.registration_refused", generation=generation, status=status, detail=body.get("detail"))
        return
    log("role.acquired", generation=generation)
    next_write = time.monotonic()
    while not stop.is_set():
        if time.monotonic() >= next_write:
            next_write += WRITE_EVERY_S
            status, body = api(
                "/internal/pace", {"campaign_id": CAMPAIGN, "delta": STEP, "owner": INSTANCE, "generation": generation}
            )
            if status == 200:
                log("pace.written", generation=generation, impressions_per_hour=body["impressions_per_hour"])
            else:
                log(
                    "pace.rejected",
                    generation=generation,
                    status=status,
                    reason=body.get("type", "").rsplit("/", 1)[-1],
                )
                return  # someone newer owns the role
        if client.keepalive(lease) <= 0:
            log("role.lost", generation=generation, why="lease expired")
            return
        stop.wait(1)


def main() -> None:
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    client = Etcd(ETCD_URL)
    log("coordinator.started", lease_ttl_s=LEASE_TTL_S, role=ROLE_KEY)
    while not stop.is_set():
        try:
            acquired = try_acquire(client)
            if acquired:
                own(client, *acquired)
            else:
                stop.wait(1)
        except OSError as error:  # etcd or api not reachable yet
            log("coordinator.error", error=type(error).__name__)
            stop.wait(1)
    log("coordinator.stopped")


if __name__ == "__main__":
    main()
