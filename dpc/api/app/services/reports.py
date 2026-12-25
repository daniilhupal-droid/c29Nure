"""DPC ЛР4: batch report "CTR and spend by campaign and site" (Spark) and its reference.

refresh -> spark-runner starts jobs/report.py on the Spark cluster; the job joins the history
(ad events, Parquet) with the reference table of sites and groups by (campaign_id, site); it writes
the result into a NEW folder and then atomically replaces the pointer file (Д4.3), so a reader
sees either the old report or the new one, never half of it.
The reference is computed here WITHOUT Spark (pyarrow) from the same Parquet files (O4.3)."""

from pathlib import Path

import httpx
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from c29_shared.dpc_models import Report, ReportJob, ReportRow

from .. import config
from ..problems import Problem

DATA = Path(config.DATA_DIR)
FACTS, DIM = DATA / "history", DATA / "sites"
POINTER = DATA / "reports" / "current"
_last_run: str | None = None


async def refresh() -> ReportJob:
    global _last_run
    if not FACTS.exists() or not DIM.exists():
        raise Problem(
            503,
            "no-data",
            "No history data yet: run the history generator (README, ЛР4)",
            headers={"Retry-After": "60"},
        )
    body = {
        "script": "report.py",
        "args": [
            "--facts",
            str(FACTS),
            "--dim",
            str(DIM),
            "--out",
            str(DATA / "reports" / "runs" / "{run}"),
            "--pointer",
            str(POINTER),
        ],
    }
    async with httpx.AsyncClient(base_url=config.RUNNER_URL, timeout=10) as http:
        reply = await http.post("/jobs", json=body)
    if reply.status_code == 409:
        raise Problem(409, "report-running", "The report is already being computed")
    reply.raise_for_status()
    job = reply.json()
    _last_run = job["run"]
    return ReportJob(run=job["run"], state=job["state"], seconds=None)


async def _job() -> ReportJob:
    if _last_run is None:
        return ReportJob(run=None, state="none")
    async with httpx.AsyncClient(base_url=config.RUNNER_URL, timeout=10) as http:
        reply = await http.get(f"/jobs/{_last_run}")
    if reply.status_code != 200:
        return ReportJob(run=_last_run, state="failed")
    job = reply.json()
    return ReportJob(run=_last_run, state=job["state"], seconds=job.get("seconds"))


def _rows(table: pa.Table) -> list[ReportRow]:
    rows = [ReportRow(**row) for row in table.to_pylist()]
    return sorted(rows, key=lambda r: (r.campaign_id, r.site))


async def report() -> Report:
    job = await _job()
    if not POINTER.exists():
        return Report(job=job, published_run=None, rows=[])
    folder = Path(POINTER.read_text(encoding="utf-8").strip())
    columns = ["campaign_id", "site", "site_name", "category", "impressions", "clicks", "spend_minor", "ctr"]
    return Report(job=job, published_run=folder.name, rows=_rows(pq.read_table(folder, columns=columns)))


def reference() -> Report:
    """Independent of Spark: the same grouping with pyarrow; CTR = total clicks / total impressions."""
    if not FACTS.exists():
        return Report(rows=[])
    facts = pq.read_table(FACTS, columns=["campaign_id", "site", "kind", "cost_minor"])
    facts = facts.append_column("is_click", pc.cast(pc.equal(facts["kind"], "click"), pa.int64()))
    facts = facts.append_column("is_impression", pc.cast(pc.equal(facts["kind"], "impression"), pa.int64()))
    grouped = facts.group_by(["campaign_id", "site"]).aggregate(
        [("is_impression", "sum"), ("is_click", "sum"), ("cost_minor", "sum")]
    )
    sites = pq.read_table(DIM, columns=["site", "site_name", "category"])
    joined = grouped.join(sites, "site", join_type="inner")
    rows = []
    for row in joined.to_pylist():
        impressions, clicks = row["is_impression_sum"], row["is_click_sum"]
        rows.append(
            {
                "campaign_id": row["campaign_id"],
                "site": row["site"],
                "site_name": row["site_name"],
                "category": row["category"],
                "impressions": impressions,
                "clicks": clicks,
                "spend_minor": row["cost_minor_sum"],
                "ctr": clicks / impressions if impressions else 0.0,
            }
        )
    return Report(rows=sorted((ReportRow(**r) for r in rows), key=lambda r: (r.campaign_id, r.site)))
