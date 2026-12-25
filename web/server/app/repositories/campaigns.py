from datetime import datetime

from psycopg import AsyncConnection

_SELECT = """SELECT c.id, c.user_id, c.title, b.budget_minor, b.spent_minor, c.cpc_minor, c.daily_limit_minor,
                    c.currency, c.status, c.version, c.created_at
               FROM campaign c JOIN campaign_budget b ON b.campaign_id = c.id"""

# Access rule of O3.2 inside the query itself: a foreign campaign is simply not found.
_VISIBLE = "(%(staff)s OR c.user_id = %(user)s)"


async def insert(conn: AsyncConnection, campaign_id: str, user_id: str, data: dict) -> None:
    await conn.execute(
        """INSERT INTO campaign (id, user_id, title, cpc_minor, daily_limit_minor)
           VALUES (%(id)s, %(user)s, %(title)s, %(cpc_minor)s, %(daily_limit_minor)s)""",
        {"id": campaign_id, "user": user_id, **data},
    )
    await conn.execute(
        "INSERT INTO campaign_budget (campaign_id, budget_minor) VALUES (%s, %s)", (campaign_id, data["budget_minor"])
    )


async def get(conn: AsyncConnection, campaign_id: str, user_id: str, staff: bool, lock: bool = False) -> dict | None:
    sql = f"{_SELECT} WHERE c.id = %(id)s AND {_VISIBLE}" + (" FOR UPDATE OF c" if lock else "")
    cur = await conn.execute(sql, {"id": campaign_id, "user": user_id, "staff": staff})
    return await cur.fetchone()


async def page(
    conn: AsyncConnection, user_id: str, staff: bool, limit: int, after: tuple[datetime, str] | None
) -> list[dict]:
    """Newest first; ties of created_at are broken by id, so the order is total and stable."""
    params: dict = {"user": user_id, "staff": staff, "limit": limit}
    where = _VISIBLE
    if after is not None:
        where += " AND (c.created_at, c.id) < (%(at)s, %(after_id)s)"
        params.update(at=after[0], after_id=after[1])
    cur = await conn.execute(f"{_SELECT} WHERE {where} ORDER BY c.created_at DESC, c.id DESC LIMIT %(limit)s", params)
    return await cur.fetchall()


async def update_fields(conn: AsyncConnection, campaign_id: str, changes: dict) -> None:
    """changes: only the columns allowed by CampaignUpdate (checked by the service); +1 version."""
    sets = ", ".join(f"{column} = %({column})s" for column in changes)
    await conn.execute(
        f"UPDATE campaign SET {sets}, version = version + 1 WHERE id = %(id)s", {**changes, "id": campaign_id}
    )


async def set_status(conn: AsyncConnection, campaign_id: str, status: str, allowed_from: tuple[str, ...]) -> bool:
    """A state transition as one conditional UPDATE: False if the campaign was not in allowed_from."""
    cur = await conn.execute(
        """UPDATE campaign SET status = %s, version = version + 1
            WHERE id = %s AND status = ANY(%s) RETURNING id""",
        (status, campaign_id, list(allowed_from)),
    )
    return await cur.fetchone() is not None
