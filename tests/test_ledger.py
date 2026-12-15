import json

import psycopg
import pytest

from meterline.attribution import invoice, margin_report
from meterline.ledger import Ledger, drain_outbox, recover_processing
from meterline.reserve import Keys


@pytest.fixture
async def ledger(db_url):
    led = await Ledger.connect(db_url)
    await led.migrate()
    await led.migrate()  # migrations are re-runnable
    yield led
    await led.close()


def usage(attempt, customer="acme", charged=30, cost=24, **kw):
    return {"attempt_id": attempt, "customer_id": customer, "model": "m", "deployment": "d", "status": "completed",
            "prompt_tokens": 10, "completion_tokens": 20, "charged_paise": charged, "cost_paise": cost, **kw}


async def test_topups_and_usage_move_the_balance_and_the_books_balance(ledger):
    assert await ledger.topup("acme", "t1", 1000)
    assert not await ledger.topup("acme", "t1", 1000)  # same id: no second credit
    assert await ledger.record_usage(usage("a1"))
    assert not await ledger.record_usage(usage("a1"))  # the outbox is at-least-once
    assert await ledger.balance("acme") == 970
    assert await ledger.trial_balance() == 0


async def test_topup_ids_are_scoped_to_their_customer(ledger):
    assert await ledger.topup("acme", "first", 100)
    assert await ledger.topup("globex", "first", 200)
    assert (await ledger.balance("acme"), await ledger.balance("globex")) == (100, 200)


async def test_rows_are_append_only(ledger):
    await ledger.topup("acme", "t1", 1000)
    for sql in ("UPDATE postings SET amount = amount * 2", "DELETE FROM journal", "TRUNCATE usage"):
        with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
            await ledger.conn.execute(sql)


async def test_an_unbalanced_entry_is_refused_at_commit(ledger):
    await ledger.topup("acme", "t1", 1000)
    with pytest.raises(psycopg.errors.RaiseException, match="does not balance"):
        async with ledger.conn.transaction():
            cur = await ledger.conn.execute("INSERT INTO journal (idempotency_key, memo) VALUES ('bad', 'x') RETURNING id")
            jid = (await cur.fetchone())[0]
            await ledger.conn.execute("INSERT INTO postings VALUES (%s, (SELECT id FROM accounts WHERE name = 'cash'), 5)", (jid,))
    assert await ledger.trial_balance() == 0


async def test_zero_amount_attempts_are_kept_as_usage_without_a_journal_entry(ledger):
    await ledger.record_usage(usage("a1", charged=0, cost=0, status="failed"))
    cur = await ledger.conn.execute("SELECT status, journal_id FROM usage")
    assert await cur.fetchall() == [("failed", None)]


async def test_outbox_drain_survives_a_crash_between_move_and_write(ledger, r, prefix):
    k = Keys(prefix)
    await r.rpush(k.outbox, json.dumps(usage("a1")), json.dumps(usage("a2")))
    await r.lmove(k.outbox, k.processing, "LEFT", "RIGHT")  # moved, then the process died before writing
    assert await recover_processing(r, k, ledger) == 1
    assert await drain_outbox(r, k, ledger) == 1
    assert await r.llen(k.outbox) == 0 and await r.llen(k.processing) == 0
    cur = await ledger.conn.execute("SELECT count(*) FROM usage")
    assert (await cur.fetchone())[0] == 2


async def test_margin_report_and_invoice_add_up_from_the_postings(ledger):
    await ledger.topup("acme", "t1", 1000)
    await ledger.topup("globex", "t2", 500)
    await ledger.record_usage(usage("a1", agent_id="planner", tool="search", charged=30, cost=24))
    await ledger.record_usage(usage("a2", agent_id="planner", tool="search", charged=10, cost=8))
    await ledger.record_usage(usage("a3", agent_id="writer", charged=50, cost=40))
    await ledger.record_usage(usage("a4", customer="globex", charged=20, cost=19))
    await ledger.record_usage(usage("a5", charged=0, cost=3, status="failed"))  # upstream failed: we ate the cost

    report = {row["customer_id"]: row for row in await margin_report(ledger.conn)}
    assert report["acme"]["revenue_paise"] == 90 and report["acme"]["cost_paise"] == 75
    assert report["acme"]["margin_paise"] == 15 and report["acme"]["attempts"] == 4 and report["acme"]["completed"] == 3
    assert report["globex"]["margin_pct"] == 5.0

    inv = await invoice(ledger.conn, "acme")
    assert inv["total_paise"] == 90 and inv["closing_balance_paise"] == 910
    assert [(line["agent_id"], line["tool"], line["requests"], line["amount_paise"]) for line in inv["lines"]] == [
        ("writer", "-", 1, 50), ("planner", "search", 2, 40)]
