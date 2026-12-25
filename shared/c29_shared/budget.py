"""The domain rule of both parts (C29 DPC card, section 6): charge one click from a campaign budget.

Site clicks are charged by Web (POST /v1/charges), partner-network clicks by DPC (queue + effect
receiver). Both call charge_click() inside their own transaction, so the rule is written once:

  1. the campaign exists and is active;
  2. INSERT click_charge with PRIMARY KEY click_id  -> every click is charged at most once,
     whichever part sees it;
  3. one conditional UPDATE: spent_minor + amount <= budget_minor -> the check and the change are
     a single statement under the row lock, concurrent clicks cannot overspend;
  4. (Web ЛР6) the daily limit in the advertiser's zone, the same way, when the flag is on.

All writes run in a savepoint: a rejected click leaves no trace, the caller's transaction goes on
(DPC still records its decision in click_effect).
"""

from dataclasses import dataclass
from datetime import datetime

from psycopg import AsyncConnection


class ChargeRejected(Exception):
    """reason: campaign-not-found | campaign-not-active | already-charged | budget-exhausted |
    daily-limit-reached"""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass
class ChargeResult:
    click_id: str
    campaign_id: str
    owner_id: str
    amount_minor: int
    currency: str
    channel: str
    charged_at: datetime
    spent_minor: int
    budget_minor: int
    exhausted: bool  # the budget cannot pay one more click at the campaign price


async def charge_click(
    conn: AsyncConnection,
    click_id: str,
    campaign_id: str,
    channel: str,
    amount_minor: int | None = None,
    daily_limit_enforced: bool = False,
) -> ChargeResult:
    """amount_minor: None = the campaign price per click (Web); DPC passes the partner's cost."""
    cur = await conn.execute(
        """SELECT c.user_id, c.status, c.cpc_minor, c.currency, c.daily_limit_minor, u.tz
             FROM campaign c JOIN app_user u ON u.id = c.user_id
            WHERE c.id = %s""",
        (campaign_id,),
    )
    campaign = await cur.fetchone()
    if campaign is None:
        raise ChargeRejected("campaign-not-found")
    if campaign["status"] != "active":
        raise ChargeRejected("campaign-not-active")
    amount = amount_minor or campaign["cpc_minor"]

    async with conn.transaction():  # savepoint
        cur = await conn.execute(
            """INSERT INTO click_charge (click_id, campaign_id, amount_minor, channel)
               VALUES (%s, %s, %s, %s) ON CONFLICT (click_id) DO NOTHING RETURNING charged_at""",
            (click_id, campaign_id, amount, channel),
        )
        charged = await cur.fetchone()
        if charged is None:
            raise ChargeRejected("already-charged")

        cur = await conn.execute(
            """UPDATE campaign_budget SET spent_minor = spent_minor + %(amount)s
                WHERE campaign_id = %(campaign)s AND spent_minor + %(amount)s <= budget_minor
            RETURNING spent_minor, budget_minor""",
            {"amount": amount, "campaign": campaign_id},
        )
        budget = await cur.fetchone()
        if budget is None:
            raise ChargeRejected("budget-exhausted")

        await _add_daily_spend(conn, campaign, campaign_id, amount, daily_limit_enforced)

    return ChargeResult(
        click_id=click_id,
        campaign_id=campaign_id,
        owner_id=campaign["user_id"],
        amount_minor=amount,
        currency=campaign["currency"],
        channel=channel,
        charged_at=charged["charged_at"],
        spent_minor=budget["spent_minor"],
        budget_minor=budget["budget_minor"],
        exhausted=budget["budget_minor"] - budget["spent_minor"] < campaign["cpc_minor"],
    )


async def _add_daily_spend(
    conn: AsyncConnection, campaign: dict, campaign_id: str, amount: int, enforced: bool
) -> None:
    """Web ЛР6. The new code always writes daily_spend (transition); it refuses a click only when
    the flag is on AND the campaign has a daily limit. Campaigns without a limit keep the old rule."""
    limit = campaign["daily_limit_minor"] if enforced else None
    if limit is not None and amount > limit:
        raise ChargeRejected("daily-limit-reached")

    cur = await conn.execute(
        """INSERT INTO daily_spend (campaign_id, day, spent_minor)
           VALUES (%(campaign)s, (now() AT TIME ZONE %(tz)s)::date, %(amount)s)
           ON CONFLICT (campaign_id, day) DO UPDATE
              SET spent_minor = daily_spend.spent_minor + EXCLUDED.spent_minor
            WHERE %(limit)s::bigint IS NULL OR daily_spend.spent_minor + EXCLUDED.spent_minor <= %(limit)s::bigint
        RETURNING spent_minor""",
        {"campaign": campaign_id, "tz": campaign["tz"], "amount": amount, "limit": limit},
    )
    if await cur.fetchone() is None:
        raise ChargeRejected("daily-limit-reached")
