"""The ledger under concurrent callers: top-ups racing the outbox drainer, and transient write failures."""

import asyncio
import json

import httpx
import pytest

from conftest import eventually
from meterline import ledger as ledger_mod
from meterline.config import Config
from meterline.gateway import create_app
from meterline.ledger import Ledger
from meterline.mock_upstream import Faults, create_mock
from meterline.prices import Deployment, Model
from meterline.reserve import Keys, Wallet


def usage(attempt, customer="acme", charged=3, cost=2, **kw):
    return {"attempt_id": attempt, "customer_id": customer, "model": "m", "deployment": "d", "status": "completed",
            "prompt_tokens": 10, "completion_tokens": 20, "charged_paise": charged, "cost_paise": cost, **kw}


async def test_concurrent_transactions_on_one_ledger_do_not_nest(db_url):
    """A failing write must not roll back another task's top-up that happened to run inside its transaction."""
    led = await Ledger.connect(db_url)
    await led.migrate()
    try:
        bad = [usage(f"bad{i}", charged="not a number") for i in range(10)]
        results = await asyncio.gather(*(led.topup("acme", f"t{i}", 10) for i in range(30)),
                                       *(led.record_usage(b) for b in bad), return_exceptions=True)
        assert all(r is True for r in results[:30])
        assert all(isinstance(r, ValueError) for r in results[30:])
        assert await led.balance("acme") == 300 and await led.trial_balance() == 0
    finally:
        await led.close()


async def test_a_transient_ledger_failure_is_retried_by_the_running_drain_loop(db_url, r, prefix, monkeypatch):
    led = await Ledger.connect(db_url)
    await led.migrate()
    k = Keys(prefix)
    real, failed = led.record_usage, []

    async def flaky(rec):
        if not failed:
            failed.append(rec["attempt_id"])
            raise ConnectionError("postgres went away for a moment")
        return await real(rec)

    monkeypatch.setattr(led, "record_usage", flaky)
    await r.rpush(k.outbox, *(json.dumps(usage(f"a{i}")) for i in range(3)))
    task = asyncio.create_task(ledger_mod.drain_forever(r, k, led, idle_s=0.01, backoff_s=0.05))
    try:
        async def written():
            cur = await led.conn.execute("SELECT count(*) FROM usage")
            return (await cur.fetchone())[0] == 3 and await r.llen(k.processing) == 0 and await r.llen(k.outbox) == 0
        assert await eventually(written)
        assert failed == ["a0"]
        assert await led.balance("acme") == -9  # three charges of 3, no top-up: written once each
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await led.close()


async def test_a_record_stays_in_processing_until_its_ledger_write_commits(db_url, r, prefix, monkeypatch):
    led = await Ledger.connect(db_url)
    await led.migrate()
    k = Keys(prefix)

    async def broken(rec):
        raise ConnectionError("down")

    monkeypatch.setattr(led, "record_usage", broken)
    await r.rpush(k.outbox, json.dumps(usage("a1")))
    with pytest.raises(ConnectionError):
        await ledger_mod.drain_outbox(r, k, led)
    assert await r.llen(k.processing) == 1 and await r.llen(k.outbox) == 0
    await led.close()


async def test_topups_racing_the_drainer_leave_no_drift(serve, db_url, redis_server, prefix, r):
    mock = serve(create_mock(1, Faults(chunk_ms=1, ttft_ms=1)))
    dep = Deployment("d0", "openai/m0", 20000, 80000, api_base=f"{mock.url}/v1")
    model = Model("m", 25000, 100000, (dep,), max_output=256, default_max_tokens=32)
    gw = serve(create_app(Config(models={"m": model}, redis_url=redis_server, database_url=db_url, prefix=prefix)))
    body = {"model": "m", "messages": [{"role": "user", "content": "Why is the sky blue?"}], "max_tokens": 16}
    async with httpx.AsyncClient(timeout=60, limits=httpx.Limits(max_connections=200)) as c:
        first = await c.post(f"{gw.url}/v1/wallets/acme/topups", json={"amount_paise": 5000, "topup_id": "seed"})
        assert first.status_code == 200

        async def chat(i):
            return await c.post(f"{gw.url}/v1/chat/completions", headers={"X-Customer-Id": "acme"}, json=body)

        async def topup(i):
            return await c.post(f"{gw.url}/v1/wallets/acme/topups", json={"amount_paise": 7, "topup_id": f"t{i}"})

        resps = await asyncio.gather(*(f(i) for i in range(60) for f in (chat, topup)))
        assert all(x.status_code == 200 for x in resps), [x.text for x in resps if x.status_code != 200][:3]
        assert sum(x.json().get("status") == "ok" for x in resps if "topup_id" in x.json()) == 60

    led = await Ledger.connect(db_url)
    w = Wallet(r, prefix)
    try:
        async def drained():
            return await r.llen(Keys(prefix).outbox) == 0 and await r.llen(Keys(prefix).processing) == 0 \
                and (await w.balance("acme"))["open_holds"] == 0
        assert await eventually(drained, timeout=20)
        cur = await led.conn.execute("SELECT count(*) FROM usage")
        assert (await cur.fetchone())[0] == 60
        b = await w.balance("acme")
        assert b["available_paise"] + b["held_paise"] - await led.balance("acme") == 0
        assert await led.trial_balance() == 0
    finally:
        await led.close()
