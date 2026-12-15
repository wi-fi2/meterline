"""Who spent what: per-customer margin and an invoice, read from the ledger.

Usage rows carry the customer, agent and tool tags sent with each request. Money is never read
from the usage row itself: each row joins to its journal entry's postings, so the report adds up
the same paise the ledger balances on.
"""

from __future__ import annotations

from datetime import datetime, timezone

import psycopg

# Money per attempt comes from the postings of that attempt's journal entry.
MONEY_PER_ATTEMPT = """
WITH money AS (
  SELECT u.attempt_id,
         coalesce(sum(-p.amount) FILTER (WHERE a.name = 'revenue'), 0) AS revenue,
         coalesce(sum(p.amount)  FILTER (WHERE a.name = 'cogs'), 0)    AS cost
  FROM usage u
  LEFT JOIN postings p ON p.journal_id = u.journal_id
  LEFT JOIN accounts a ON a.id = p.account_id
  WHERE u.created_at >= %(since)s AND u.created_at < %(until)s {customer_filter}
  GROUP BY u.attempt_id
)
"""

MARGIN = MONEY_PER_ATTEMPT.format(customer_filter="") + """
SELECT u.customer_id,
       count(*)                                        AS attempts,
       count(*) FILTER (WHERE u.status = 'completed')  AS completed,
       coalesce(sum(u.prompt_tokens), 0)::bigint             AS prompt_tokens,
       coalesce(sum(u.completion_tokens), 0)::bigint         AS completion_tokens,
       sum(m.revenue)::bigint                                AS revenue_paise,
       sum(m.cost)::bigint                                   AS cost_paise,
       sum(u.uncollected_paise)::bigint                      AS uncollected_paise
FROM usage u JOIN money m USING (attempt_id)
GROUP BY u.customer_id
ORDER BY revenue_paise DESC
"""

INVOICE_LINES = MONEY_PER_ATTEMPT.format(customer_filter="AND u.customer_id = %(customer)s") + """
SELECT u.model, coalesce(u.agent_id, '-') AS agent_id, coalesce(u.tool, '-') AS tool,
       count(*) AS requests, coalesce(sum(u.prompt_tokens), 0)::bigint, coalesce(sum(u.completion_tokens), 0)::bigint,
       sum(m.revenue)::bigint AS amount_paise
FROM usage u JOIN money m USING (attempt_id)
WHERE m.revenue > 0
GROUP BY 1, 2, 3
ORDER BY amount_paise DESC
"""

WALLET_BALANCE_AT = """
SELECT -coalesce(sum(p.amount), 0)
FROM postings p JOIN accounts a ON a.id = p.account_id JOIN journal j ON j.id = p.journal_id
WHERE a.name = %(account)s AND j.created_at < %(at)s
"""


def _window(since: datetime | None, until: datetime | None) -> dict:
    return {"since": since or datetime(1970, 1, 1, tzinfo=timezone.utc), "until": until or datetime.now(timezone.utc)}


async def margin_report(conn: psycopg.AsyncConnection, since: datetime | None = None, until: datetime | None = None) -> list[dict]:
    cur = await conn.execute(MARGIN, _window(since, until))
    cols = [d.name for d in cur.description]
    rows = [dict(zip(cols, r)) for r in await cur.fetchall()]
    for r in rows:
        r["margin_paise"] = r["revenue_paise"] - r["cost_paise"]
        r["margin_pct"] = round(100 * r["margin_paise"] / r["revenue_paise"], 2) if r["revenue_paise"] else None
    return rows


async def invoice(conn: psycopg.AsyncConnection, customer: str, since: datetime | None = None, until: datetime | None = None) -> dict:
    w = _window(since, until)
    cur = await conn.execute(INVOICE_LINES, {**w, "customer": customer})
    lines = [{"model": m, "agent_id": a, "tool": t, "requests": n, "prompt_tokens": p, "completion_tokens": c, "amount_paise": amt}
             for m, a, t, n, p, c, amt in await cur.fetchall()]
    balances = {}
    for label, at in (("opening_balance_paise", w["since"]), ("closing_balance_paise", w["until"])):
        cur = await conn.execute(WALLET_BALANCE_AT, {"account": f"wallet:{customer}", "at": at})
        balances[label] = int((await cur.fetchone())[0])
    period = {"from": w["since"].isoformat(), "to": w["until"].isoformat()}
    return {"customer_id": customer, "currency": "INR", "unit": "paise", "period": period,
            "lines": lines, "total_paise": sum(line["amount_paise"] for line in lines), **balances}
