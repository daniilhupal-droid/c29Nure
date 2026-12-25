"""State of the shared resource and the separate test copy of the rule (O1.4)."""

import asyncio

from psycopg import AsyncConnection


async def state(conn: AsyncConnection, campaign_id: str) -> dict | None:
    if campaign_id.startswith("test-"):
        sql = """SELECT b.campaign_id, b.budget_minor, b.spent_minor,
                        coalesce(sum(c.amount_minor), 0) AS charged_minor, count(c.click_id) AS charges
                   FROM test_budget b LEFT JOIN test_charge c ON c.campaign_id = b.campaign_id
                  WHERE b.campaign_id = %s GROUP BY b.campaign_id"""
    else:
        sql = """SELECT b.campaign_id, b.budget_minor, b.spent_minor,
                        coalesce(sum(c.amount_minor), 0) AS charged_minor, count(c.click_id) AS charges
                   FROM campaign_budget b LEFT JOIN click_charge c ON c.campaign_id = b.campaign_id
                  WHERE b.campaign_id = %s GROUP BY b.campaign_id"""
    cur = await conn.execute(sql, (campaign_id,))
    return await cur.fetchone()


async def test_charge_locked(conn: AsyncConnection, click_id: str, campaign_id: str, cost: int) -> str | None:
    """Critical section = ONE conditional UPDATE (check + change together). None = charged."""
    cur = await conn.execute(
        """UPDATE test_budget SET spent_minor = spent_minor + %(cost)s
            WHERE campaign_id = %(c)s AND spent_minor + %(cost)s <= budget_minor RETURNING spent_minor""",
        {"cost": cost, "c": campaign_id},
    )
    if await cur.fetchone() is None:
        return "budget-exhausted"
    await conn.execute(
        "INSERT INTO test_charge (click_id, campaign_id, amount_minor) VALUES (%s, %s, %s)",
        (click_id, campaign_id, cost),
    )
    return None


async def test_charge_unprotected(conn: AsyncConnection, click_id: str, campaign_id: str, cost: int) -> str | None:
    """The TYPICAL ERROR kept on purpose (RESOURCE_MODE=unprotected): read, decide, write the
    computed value. Two workers read the same spent_minor, both pass the check, the second write
    overwrites the first -> overspending and spent_minor != sum of charges."""
    cur = await conn.execute("SELECT spent_minor, budget_minor FROM test_budget WHERE campaign_id = %s", (campaign_id,))
    row = await cur.fetchone()
    if row is None or row["spent_minor"] + cost > row["budget_minor"]:
        return "budget-exhausted"
    await asyncio.sleep(0.005)  # the gap between the check and the write that other workers fall into
    await conn.execute(
        "UPDATE test_budget SET spent_minor = %s WHERE campaign_id = %s", (row["spent_minor"] + cost, campaign_id)
    )
    await conn.execute(
        "INSERT INTO test_charge (click_id, campaign_id, amount_minor) VALUES (%s, %s, %s)",
        (click_id, campaign_id, cost),
    )
    return None
