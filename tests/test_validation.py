"""Requests and top-ups the wallet must refuse before any money moves, and idempotency-key reuse."""

import httpx
import pytest

from meterline.config import Config
from meterline.gateway import create_app
from meterline.ledger import Ledger, TopupConflict
from meterline.mock_upstream import Faults, create_mock
from meterline.prices import Deployment, Model
from meterline.reserve import Wallet

PROMPT = [{"role": "user", "content": "Explain why the sky is blue in two paragraphs."}]


@pytest.fixture
def gw(serve, db_url, redis_server, prefix):
    mock = serve(create_mock(1, Faults(chunk_ms=5)))
    dep = Deployment("d0", "openai/m0", 20000, 80000, api_base=f"{mock.url}/v1")
    model = Model("m", 25000, 100000, (dep,), max_output=256, default_max_tokens=128)
    app = serve(create_app(Config(models={"m": model}, redis_url=redis_server, database_url=db_url, prefix=prefix)))
    return app.url, mock.url


async def calls(mock):
    async with httpx.AsyncClient() as c:
        return len((await c.get(f"{mock}/mock/calls")).json())


@pytest.mark.parametrize("extra", [{"max_tokens": -50}, {"max_tokens": 0}, {"max_tokens": "64"}, {"max_tokens": 12.5},
                                   {"max_tokens": True}, {"max_completion_tokens": -1}])
async def test_invalid_token_limits_are_refused_before_admission(gw, r, prefix, extra):
    base, mock = gw
    async with httpx.AsyncClient(timeout=30) as c:
        await c.post(f"{base}/v1/wallets/acme/topups", json={"amount_paise": 1000, "topup_id": "t"})
        resp = await c.post(f"{base}/v1/chat/completions", headers={"X-Customer-Id": "acme"},
                            json={"model": "m", "messages": PROMPT, **extra})
    assert resp.status_code == 400 and resp.json()["error"]["type"] == "invalid_request"
    assert await Wallet(r, prefix).balance("acme") == {"available_paise": 1000, "held_paise": 0, "open_holds": 0}
    assert await calls(mock) == 0


@pytest.mark.parametrize("body", [{"amount_paise": 0}, {"amount_paise": -500}, {"amount_paise": "500"}, {"amount_paise": 5.5},
                                  {"amount_paise": True}, {}, {"amount_paise": 100, "topup_id": 7}])
async def test_non_positive_or_malformed_topups_are_400(gw, r, prefix, db_url, body):
    base, _ = gw
    async with httpx.AsyncClient() as c:
        resp = await c.post(f"{base}/v1/wallets/acme/topups", json=body)
    assert resp.status_code == 400 and resp.json()["error"]["type"] == "invalid_request"
    assert (await Wallet(r, prefix).balance("acme"))["available_paise"] == 0
    led = await Ledger.connect(db_url)
    try:
        assert await led.balance("acme") == 0
    finally:
        await led.close()


async def test_customer_ids_with_braces_are_refused(gw):
    base, _ = gw
    async with httpx.AsyncClient() as c:
        resp = await c.post(f"{base}/v1/chat/completions", headers={"X-Customer-Id": "a}:x"}, json={"model": "m", "messages": PROMPT})
        assert resp.status_code == 400 and resp.json()["error"]["type"] == "invalid_customer"
        resp = await c.post(f"{base}/v1/wallets/a%7Bb/topups", json={"amount_paise": 10})
        assert resp.status_code == 400 and resp.json()["error"]["type"] == "invalid_customer"


async def test_a_retried_topup_must_carry_the_amount_the_ledger_recorded(gw, r, prefix, db_url):
    base, _ = gw
    async with httpx.AsyncClient() as c:
        first = await c.post(f"{base}/v1/wallets/acme/topups", json={"amount_paise": 500, "topup_id": "t1"})
        same = await c.post(f"{base}/v1/wallets/acme/topups", json={"amount_paise": 500, "topup_id": "t1"})
        other = await c.post(f"{base}/v1/wallets/acme/topups", json={"amount_paise": 50_000, "topup_id": "t1"})
    assert first.json()["status"] == "ok" and same.json()["status"] == "duplicate"
    assert other.status_code == 409 and other.json()["error"]["type"] == "topup_conflict"
    assert other.json()["error"]["recorded_paise"] == 500
    assert (await Wallet(r, prefix).balance("acme"))["available_paise"] == 500


async def test_a_topup_written_only_to_the_ledger_is_credited_to_redis_on_retry(gw, r, prefix, db_url):
    base, _ = gw
    led = await Ledger.connect(db_url)
    await led.migrate()
    try:
        assert await led.topup("acme", "t1", 300)  # the gateway died after the ledger write, before Redis
        async with httpx.AsyncClient() as c:
            resp = await c.post(f"{base}/v1/wallets/acme/topups", json={"amount_paise": 300, "topup_id": "t1"})
        assert resp.status_code == 200 and resp.json()["available_paise"] == 300
        assert await led.balance("acme") == 300
    finally:
        await led.close()


async def test_topup_keys_do_not_collide_across_customers(db_url):
    led = await Ledger.connect(db_url)
    await led.migrate()
    try:
        assert await led.topup("a:b", "c", 100)
        assert await led.topup("a", "b:c", 200)
        assert (await led.balance("a:b"), await led.balance("a")) == (100, 200)
        with pytest.raises(TopupConflict):
            await led.topup("a", "b:c", 201)
        with pytest.raises(ValueError):
            await led.topup("a", "neg", -1)
    finally:
        await led.close()


async def test_an_idempotency_key_reused_with_a_different_body_is_422(gw, r, prefix):
    base, mock = gw
    headers = {"X-Customer-Id": "acme", "Idempotency-Key": "k1"}
    async with httpx.AsyncClient(timeout=30) as c:
        await c.post(f"{base}/v1/wallets/acme/topups", json={"amount_paise": 1000, "topup_id": "t"})
        first = await c.post(f"{base}/v1/chat/completions", headers=headers, json={"model": "m", "messages": PROMPT, "max_tokens": 16})
        changed = [{"role": "user", "content": "Something else entirely."}]
        url = f"{base}/v1/chat/completions"
        reused = await c.post(url, headers=headers, json={"model": "m", "messages": changed, "max_tokens": 16})
        bigger = await c.post(url, headers=headers, json={"model": "m", "messages": PROMPT, "max_tokens": 64})
        replay = await c.post(f"{base}/v1/chat/completions", headers=headers,
                              json={"model": "m", "messages": PROMPT, "max_tokens": 16, "stream": True})
    assert first.status_code == 200
    assert reused.status_code == 422 and reused.json()["error"]["type"] == "idempotency_key_reused"
    assert bigger.status_code == 422
    assert replay.status_code == 200 and replay.headers["x-meterline-replayed"] == "true"
    assert await calls(mock) == 1
    charged = first.json()["meterline"]["charged_paise"]
    assert (await Wallet(r, prefix).balance("acme"))["available_paise"] == 1000 - charged


async def test_the_lua_scripts_refuse_negative_amounts(r, prefix):
    w = Wallet(r, prefix)
    await w.topup("c", "seed", 100)
    for bad in (-1, -100):
        with pytest.raises(ValueError):
            await w.reserve("c", f"a{bad}", bad)
        with pytest.raises(ValueError):
            await w.topup("c", f"t{bad}", bad)
    with pytest.raises(ValueError):
        await w.topup("c", "zero", 0)
    assert (await w.reserve("c", "a", 40)).status == "ok"
    with pytest.raises(ValueError):
        await w.settle("c", "a", -30, {"attempt_id": "a", "customer_id": "c"})
    assert await w.balance("c") == {"available_paise": 60, "held_paise": 40, "open_holds": 1}  # the hold is untouched
    assert (await w.settle("c", "a", 25, {"attempt_id": "a", "customer_id": "c"})).charged == 25
    assert (await w.balance("c"))["available_paise"] == 75
