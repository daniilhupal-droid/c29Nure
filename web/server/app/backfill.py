"""ЛР6 (O6.1), step 3: fill daily_spend from the click history, then check it.

    docker compose run --rm app-a python -m app.backfill          # backfill in batches + check
    docker compose run --rm app-a python -m app.backfill --check  # only the check

Batch = one campaign: under the row lock of its budget (the same lock every charge takes) the
spend per local day of the advertiser is recomputed from click_charge and written with an upsert.
Charges of that campaign wait a few milliseconds; other campaigns are not touched. Running it
again gives the same result. The check compares every (campaign, day) with click_charge and
prints OK only if nothing differs - only then DAILY_LIMIT_ENFORCED may be turned on.
"""

import argparse
import asyncio

from . import db
from .jsonlog import log

_RECOMPUTE = """
INSERT INTO daily_spend (campaign_id, day, spent_minor)
SELECT ch.campaign_id, (ch.charged_at AT TIME ZONE u.tz)::date, sum(ch.amount_minor)
  FROM click_charge ch JOIN campaign c ON c.id = ch.campaign_id JOIN app_user u ON u.id = c.user_id
 WHERE ch.campaign_id = %s
 GROUP BY 1, 2
ON CONFLICT (campaign_id, day) DO UPDATE SET spent_minor = EXCLUDED.spent_minor
"""

_DIFFERENCES = """
WITH truth AS (
    SELECT ch.campaign_id, (ch.charged_at AT TIME ZONE u.tz)::date AS day, sum(ch.amount_minor) AS spent
      FROM click_charge ch JOIN campaign c ON c.id = ch.campaign_id JOIN app_user u ON u.id = c.user_id
     GROUP BY 1, 2)
SELECT coalesce(t.campaign_id, d.campaign_id) AS campaign_id, coalesce(t.day, d.day) AS day,
       t.spent AS from_clicks, d.spent_minor AS in_daily_spend
  FROM truth t FULL JOIN daily_spend d ON d.campaign_id = t.campaign_id AND d.day = t.day
 WHERE t.spent IS DISTINCT FROM d.spent_minor AND coalesce(t.spent, 0) + coalesce(d.spent_minor, 0) > 0
"""


async def backfill() -> int:
    async with db.connection() as conn:
        cur = await conn.execute("SELECT campaign_id FROM campaign_budget ORDER BY campaign_id")
        ids = [row["campaign_id"] for row in await cur.fetchall()]
    for number, campaign_id in enumerate(ids, 1):
        async with db.connection() as conn, conn.transaction():
            await conn.execute("SELECT 1 FROM campaign_budget WHERE campaign_id = %s FOR UPDATE", (campaign_id,))
            await conn.execute(_RECOMPUTE, (campaign_id,))
        log("backfill.batch", campaign_id=campaign_id, done=number, total=len(ids))
    return len(ids)


async def check() -> bool:
    async with db.connection() as conn:
        cur = await conn.execute(_DIFFERENCES)
        rows = await cur.fetchall()
    for row in rows[:20]:
        log("backfill.difference", **row)
    log("backfill.check", ok=not rows, differences=len(rows))
    print("OK: daily_spend matches click_charge" if not rows else f"DIFFERENT: {len(rows)} (campaign, day) pairs")
    return not rows


async def main(only_check: bool) -> int:
    await db.open_pool(size=2)
    try:
        if not only_check:
            await backfill()
        return 0 if await check() else 1
    finally:
        await db.close_pool()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    raise SystemExit(asyncio.run(main(parser.parse_args().check)))
