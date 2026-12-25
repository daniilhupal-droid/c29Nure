from psycopg import AsyncConnection


async def get(conn: AsyncConnection, click_id: str, user_id: str, staff: bool) -> dict | None:
    cur = await conn.execute(
        """SELECT ch.click_id, ch.campaign_id, ch.amount_minor, c.currency, ch.channel, ch.charged_at,
                  b.spent_minor, b.budget_minor
             FROM click_charge ch
             JOIN campaign c ON c.id = ch.campaign_id
             JOIN campaign_budget b ON b.campaign_id = ch.campaign_id
            WHERE ch.click_id = %(click)s AND (%(staff)s OR c.user_id = %(user)s)""",
        {"click": click_id, "user": user_id, "staff": staff},
    )
    return await cur.fetchone()
