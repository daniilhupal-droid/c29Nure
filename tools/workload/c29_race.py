"""Web O2.1 experiment: 1000 concurrent clicks through app-a AND app-b, budget for 300 clicks.

validate() logs in as the advertiser, creates a campaign with budget = 300 * cpc and publishes it
through the Web API (the simulator may reject a publication: then it tries a new one). Every run
charges one new click. From the project root:

    python3 tools/workload/run.py tools/workload/c29_race.py \\
        --base a=http://localhost:8001 --base b=http://localhost:8002 \\
        --runs 1000 --rate 1000 --concurrency 50 --out runs/race

Expected: 300 answers 201, 700 answers 409 (budget-exhausted). The campaign id is written to
runs/race-campaign.txt; check the final state:
    curl -s -H "Authorization: Bearer $TOKEN" localhost:8080/v1/campaigns/$(cat runs/race-campaign.txt)
spent_minor must be exactly 300 * cpc = budget_minor, never more.
"""

import json
import time
import urllib.request
from pathlib import Path
from uuid import uuid4

_token = ""
_campaign = ""


def _http(base, method, path, body=None, token=None, headers=None):
    request = urllib.request.Request(
        base + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={
            "Content-Type": "application/json",
            **({"Authorization": f"Bearer {token}"} if token else {}),
            **(headers or {}),
        },
    )
    with urllib.request.urlopen(request, timeout=10) as reply:
        return json.loads(reply.read() or b"{}"), dict(reply.headers)


def validate(bases, settings):
    global _token, _campaign
    if not {"a", "b"} <= set(bases):
        raise ValueError("supply --base a=... --base b=...")
    base = bases["a"]
    clicks, cpc = int(settings.get("clicks", "300")), int(settings.get("cpc", "50"))
    _token = _http(
        base,
        "POST",
        "/v1/auth/login",
        {"login": settings.get("login", "alice"), "password": settings.get("password", "alice-pass")},
    )[0]["access_token"]
    for _ in range(10):
        campaign = _http(
            base,
            "POST",
            "/v1/campaigns",
            {"title": "Гонка кліків", "budget_minor": clicks * cpc, "cpc_minor": cpc},
            _token,
        )[0]
        _, headers = _http(
            base, "POST", f"/v1/campaigns/{campaign['id']}/publications", {}, _token, {"Idempotency-Key": str(uuid4())}
        )
        location = headers.get("Location") or headers.get("location")
        for _ in range(60):
            op = _http(base, "GET", location, token=_token)[0]
            if op["status"] in ("succeeded", "failed"):
                break
            time.sleep(1)
        if op["status"] == "succeeded":
            _campaign = campaign["id"]
            Path(settings.get("campaign_file", "runs/race-campaign.txt")).parent.mkdir(parents=True, exist_ok=True)
            Path(settings.get("campaign_file", "runs/race-campaign.txt")).write_text(_campaign)
            print(f"campaign {_campaign}: budget {clicks * cpc}, cpc {cpc}")
            return
    raise ValueError("the advertising network rejected 10 publications in a row")


def scenario(ctx):
    ctx.request(
        "POST",
        "/v1/charges",
        service="a" if ctx.index % 2 == 0 else "b",
        body={"click_id": f"race-{uuid4()}", "campaign_id": _campaign},
        headers={"Authorization": f"Bearer {_token}", "Idempotency-Key": str(uuid4())},
        expected=(201, 409),
        label="charge",
    )
