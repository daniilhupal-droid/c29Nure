"""Web O6.4 load during a rolling update: charge a click, read it, read the campaign list.

Every run charges a new click of campaign c-load (big budget) through nginx with a new
Idempotency-Key; 429/503 and a lost connection are sent again with THE SAME key after a pause,
so a repeat never charges twice. From the project root, while `sh web/tools/rolling-update.sh`
replaces app-a and app-b in another terminal:

    python3 tools/workload/run.py tools/workload/c29_load.py --base api=http://localhost:8080 \\
        --duration 90 --rate 10 --concurrency 10 --out runs/update

Technical errors = answers other than 2xx/409 after the repeats (the guide: at most 0.5 %).
"""

import json
import urllib.request
from uuid import uuid4

REPEAT = (429, 502, 503, 504)
_token = ""


def validate(bases, settings):
    global _token
    if "api" not in bases:
        raise ValueError("supply --base api=http://localhost:8080")
    body = json.dumps({"login": settings.get("login", "alice"), "password": settings.get("password", "alice-pass")})
    request = urllib.request.Request(
        bases["api"] + "/v1/auth/login", data=body.encode(), headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(request, timeout=10) as reply:
        _token = json.loads(reply.read())["access_token"]


def call(ctx, method, path, *, label, final, body=None, key=None):
    headers = {"Authorization": f"Bearer {_token}", **({"Idempotency-Key": key} if key else {})}
    for _attempt in range(3):
        response = ctx.request(method, path, body=body, headers=headers, expected=(*final, *REPEAT), label=label)
        if response.status not in REPEAT:
            return response
        ctx.wait(float(response.headers.get("retry-after", "1")))
    ctx.check(False, f"{label}: no final answer after 3 attempts")


def scenario(ctx):
    click = f"load-{uuid4()}"
    call(
        ctx,
        "POST",
        "/v1/charges",
        label="charge",
        final=(201, 409),
        key=str(uuid4()),
        body={"click_id": click, "campaign_id": ctx.settings.get("campaign", "c-load")},
    )
    call(ctx, "GET", f"/v1/charges/{click}", label="read", final=(200, 404))
    call(ctx, "GET", "/v1/campaigns?limit=5", label="list", final=(200,))
