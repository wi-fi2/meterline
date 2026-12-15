"""Measure what the ledger's indexes buy, on a synthetic ledger of known size.

Builds 2,000 customers x 500 settled requests (1M usage rows, 2M usage postings) over 90 days,
then times the two hot read queries with and without the index each relies on:

- wallet balance: sum of one customer's postings (postings_account, an index-only scan)
- invoice window: one customer's usage over 30 days (usage_customer_time)

Each index is dropped inside a transaction that is rolled back, so the schema is unchanged.
Bulk load runs with triggers off (session_replication_role = replica, superuser only): the
balance check would otherwise run once per posting. Writes results/index_bench.json.

Usage: python scripts/index_bench.py [DATABASE_URL]   (default: a throwaway local Postgres)
"""

import asyncio
import contextlib
import json
import random
import statistics
import sys
import time
from pathlib import Path

import psycopg

from meterline import devservices
from meterline.ledger import Ledger

CUSTOMERS, PER_CUSTOMER, RUNS = 2000, 500, 30

LOAD = f"""
SET session_replication_role = replica;
INSERT INTO accounts (name, kind) SELECT 'wallet:c' || i, 'liability' FROM generate_series(1, {CUSTOMERS}) i;
INSERT INTO accounts (name, kind) VALUES ('revenue', 'revenue'), ('cash', 'asset');
INSERT INTO journal (id, idempotency_key, memo, created_at)
  SELECT g, 'usage:' || g, 'bench', now() - (random() * interval '90 days') FROM generate_series(1, {CUSTOMERS * PER_CUSTOMER}) g;
INSERT INTO postings (journal_id, account_id, amount)
  SELECT g, (SELECT id FROM accounts WHERE name = 'wallet:c' || (1 + g % {CUSTOMERS})), 10 + g % 50
  FROM generate_series(1, {CUSTOMERS * PER_CUSTOMER}) g;
INSERT INTO postings (journal_id, account_id, amount)
  SELECT g, (SELECT id FROM accounts WHERE name = 'revenue'), -(10 + g % 50) FROM generate_series(1, {CUSTOMERS * PER_CUSTOMER}) g;
INSERT INTO usage (attempt_id, journal_id, customer_id, model, status, prompt_tokens, completion_tokens, charged_paise, created_at)
  SELECT 'a' || g, g, 'c' || (1 + g % {CUSTOMERS}), 'mock-large', 'completed', 50, 200, 10 + g % 50, j.created_at
  FROM generate_series(1, {CUSTOMERS * PER_CUSTOMER}) g JOIN journal j ON j.id = g;
SET session_replication_role = origin;
"""

BALANCE = """SELECT -coalesce(sum(p.amount), 0) FROM postings p JOIN accounts a ON a.id = p.account_id WHERE a.name = %s"""
WINDOW = """SELECT count(*), sum(charged_paise) FROM usage WHERE customer_id = %s
            AND created_at >= now() - interval '60 days' AND created_at < now() - interval '30 days'"""


def timed(conn, sql, args_fn) -> dict:
    times = []
    for _ in range(RUNS):
        t0 = time.perf_counter()
        conn.execute(sql, args_fn()).fetchall()
        times.append((time.perf_counter() - t0) * 1000)
    plan = conn.execute("EXPLAIN (FORMAT JSON) " + sql, args_fn()).fetchone()[0][0]["Plan"]
    nodes, stack = [], [plan]
    while stack:
        n = stack.pop()
        nodes.append(n["Node Type"] + (f" on {n['Relation Name']}" if "Relation Name" in n else "")
                     + (f" using {n['Index Name']}" if "Index Name" in n else ""))
        stack.extend(n.get("Plans", []))
    return {"median_ms": round(statistics.median(times), 3), "p95_ms": round(sorted(times)[int(0.95 * RUNS)], 3), "plan": nodes}


def main(url: str | None) -> None:
    with contextlib.ExitStack() as stack:
        url = url or stack.enter_context(devservices.postgres())

        async def migrate():
            led = await Ledger.connect(url)
            await led.migrate()
            await led.close()
        asyncio.run(migrate())
        rng = random.Random(0)
        with psycopg.connect(url, autocommit=True) as conn:
            t0 = time.time()
            conn.execute(LOAD)
            conn.execute("VACUUM ANALYZE")
            load_s = round(time.time() - t0, 1)
            size = conn.execute("SELECT pg_size_pretty(pg_database_size(current_database()))").fetchone()[0]
            out = {"customers": CUSTOMERS, "requests_per_customer": PER_CUSTOMER,
                   "postings": conn.execute("SELECT count(*) FROM postings").fetchone()[0], "database_size": size, "load_s": load_s,
                   "runs_per_query": RUNS, "postgres": conn.execute("SHOW server_version").fetchone()[0]}
            for label, sql, index, args in (
                ("wallet_balance", BALANCE, "postings_account", lambda: (f"wallet:c{rng.randint(1, CUSTOMERS)}",)),
                ("invoice_window", WINDOW, "usage_customer_time", lambda: (f"c{rng.randint(1, CUSTOMERS)}",)),
            ):
                with_index = timed(conn, sql, args)
                with conn.transaction():
                    conn.execute(f"DROP INDEX {index}")
                    without = timed(conn, sql, args)
                    raise psycopg.Rollback()  # put the index back
                out[label] = {"index": index, "with_index": with_index, "without_index": without}
                print(label, json.dumps(out[label]), flush=True)
    Path("results").mkdir(exist_ok=True)
    Path("results/index_bench.json").write_text(json.dumps(out, indent=1))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else None)
