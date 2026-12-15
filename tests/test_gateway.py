"""The gateway end to end: real HTTP, LiteLLM, the mock upstream, Redis and Postgres."""

import asyncio
import json

import httpx
import psycopg
import pytest

from conftest import eventually
from meterline.config import Config
from meterline.gateway import create_app
from meterline.mock_upstream import Faults, create_mock
from meterline.prices import Deployment, Model
from meterline.reserve import Wallet

PROMPT = [{"role": "user", "content": "Explain why the sky is blue in two paragraphs."}]


@pytest.fixture
def gateway(serve, db_url, redis_server, prefix):
    """Start mocks and a gateway; returns a function so each test picks its faults and mode."""

    def start(mode="reserve", primary=None, fallback=None, **cfg):
        primary = primary or Faults(chunk_ms=5)
        mocks = [serve(create_mock(1, primary))] + ([serve(create_mock(2, fallback))] if fallback else [])
        deps = tuple(Deployment(f"d{i}", f"openai/m{i}", 20000, 80000, api_base=f"{m.url}/v1") for i, m in enumerate(mocks))
        model = Model("m", 25000, 100000, deps, max_output=256, default_max_tokens=128)
        config = Config(models={"m": model}, mode=mode, redis_url=redis_server, database_url=db_url, prefix=prefix, **cfg)
        gw = serve(create_app(config))
        return gw.url, mocks
    return start


async def topup(base, customer, amount):
    async with httpx.AsyncClient() as c:
        resp = await c.post(f"{base}/v1/wallets/{customer}/topups", json={"amount_paise": amount, "topup_id": f"t-{customer}"})
        resp.raise_for_status()


async def stream(base, customer="acme", key=None, max_tokens=64, stop_after=None):
    headers = {"X-Customer-Id": customer, **({"Idempotency-Key": key} if key else {})}
    body = {"model": "m", "messages": PROMPT, "stream": True, "max_tokens": max_tokens}
    events = []
    async with httpx.AsyncClient(timeout=30) as c, c.stream("POST", f"{base}/v1/chat/completions", json=body, headers=headers) as resp:
        if resp.status_code != 200:
            return resp.status_code, json.loads(await resp.aread()), resp.headers
        async for line in resp.aiter_lines():
            if line.startswith("data: ") and line != "data: [DONE]":
                events.append(json.loads(line[6:]))
                if stop_after and len(events) >= stop_after:
                    break
    return resp.status_code, events, resp.headers


async def usage_rows(db_url):
    async with await psycopg.AsyncConnection.connect(db_url) as conn:
        cur = await conn.execute("SELECT status, prompt_tokens, completion_tokens, charged_paise, held_paise, deployment FROM usage")
        return await cur.fetchall()


async def test_a_streamed_request_is_charged_its_reported_usage(gateway, db_url, r, prefix):
    base, _ = gateway()
    await topup(base, "acme", 1000)
    status, events, headers = await stream(base)
    assert status == 200
    final = events[-1]
    p, c = final["usage"]["prompt_tokens"], final["usage"]["completion_tokens"]
    price = -(-(p * 25000 + c * 100000) // 1_000_000)
    assert final["meterline"]["charged_paise"] == price and final["meterline"]["balance_paise"] == 1000 - price
    assert int(headers["x-meterline-hold-paise"]) >= price
    rows = await eventually(lambda: usage_rows(db_url))
    assert rows == [("completed", p, c, price, int(headers["x-meterline-hold-paise"]), "d0")]
    assert await Wallet(r, prefix).balance("acme") == {"available_paise": 1000 - price, "held_paise": 0, "open_holds": 0}


async def test_insufficient_balance_is_refused_before_the_upstream_call(gateway):
    base, mocks = gateway()
    await topup(base, "acme", 3)
    status, body, _ = await stream(base)
    assert status == 402 and body["error"]["type"] == "insufficient_balance" and body["error"]["available_paise"] == 3
    async with httpx.AsyncClient() as c:
        assert (await c.get(f"{mocks[0].url}/mock/calls")).json() == []


async def test_429s_fall_back_to_the_second_deployment_and_open_the_circuit(gateway):
    base, mocks = gateway(primary=Faults(p429=1.0), fallback=Faults(chunk_ms=1))
    await topup(base, "acme", 10_000)
    for _ in range(4):
        status, events, headers = await stream(base, max_tokens=8)
        assert status == 200 and headers["x-meterline-deployment"] == "d1"
    async with httpx.AsyncClient() as c:
        assert len((await c.get(f"{mocks[0].url}/mock/calls")).json()) == 3  # the 4th skipped the open circuit
        assert (await c.get(f"{base}/healthz")).json()["breakers"]["d0"] == "open"


async def test_all_deployments_failing_releases_the_hold(gateway, r, prefix, db_url):
    base, _ = gateway(primary=Faults(p500=1.0))
    await topup(base, "acme", 1000)
    status, body, _ = await stream(base)
    assert status == 502 and body["error"]["type"] == "upstream_error"
    assert (await Wallet(r, prefix).balance("acme"))["available_paise"] == 1000
    assert [row[0] for row in await eventually(lambda: usage_rows(db_url))] == ["failed"]


async def test_client_disconnect_mid_stream_charges_only_what_was_delivered(gateway, r, prefix, db_url):
    base, _ = gateway(primary=Faults(chunk_ms=30, chunk_tokens=1))
    await topup(base, "acme", 1000)
    status, events, _ = await stream(base, max_tokens=200, stop_after=4)
    assert status == 200
    rows = await eventually(lambda: usage_rows(db_url), timeout=10)
    (state, p, c, charged, held, _), = rows
    assert state == "aborted" and 1 <= c < 200 and 0 < charged < held
    assert await Wallet(r, prefix).balance("acme") == {"available_paise": 1000 - charged, "held_paise": 0, "open_holds": 0}


async def test_upstream_dropping_mid_stream_is_not_charged(gateway, r, prefix, db_url):
    base, _ = gateway(primary=Faults(p_disconnect=1.0, chunk_ms=1))
    await topup(base, "acme", 1000)
    status, events, _ = await stream(base, max_tokens=100)
    assert status == 200 and events[-1]["error"]["type"] == "upstream_error"
    rows = await eventually(lambda: usage_rows(db_url))
    assert rows[0][0] == "failed" and rows[0][3] == 0
    assert (await Wallet(r, prefix).balance("acme"))["available_paise"] == 1000


async def test_retries_with_one_idempotency_key_are_charged_once(gateway, r, prefix, db_url):
    base, mocks = gateway(primary=Faults(chunk_ms=20))
    await topup(base, "acme", 1000)
    first, second = await asyncio.gather(stream(base, key="k1"), stream(base, key="k1"))
    assert sorted([first[0], second[0]]) == [200, 409]  # the duplicate arrived while the first was in flight
    status, events, headers = await stream(base, key="k1")  # the client lost the response and retries
    assert status == 200 and headers["x-meterline-replayed"] == "true"
    done = first if first[0] == 200 else second
    text = lambda evs: "".join(e["choices"][0]["delta"].get("content", "") for e in evs if e.get("choices"))
    assert text(events) == text(done[1])
    rows = await eventually(lambda: usage_rows(db_url))
    assert len(rows) == 1
    async with httpx.AsyncClient() as c:
        assert len((await c.get(f"{mocks[0].url}/mock/calls")).json()) == 1


async def test_non_streaming_requests_are_metered_the_same_way(gateway, db_url):
    base, _ = gateway()
    await topup(base, "acme", 1000)
    async with httpx.AsyncClient(timeout=30) as c:
        resp = await c.post(f"{base}/v1/chat/completions", headers={"X-Customer-Id": "acme", "X-Agent-Id": "a", "X-Tool": "t"},
                            json={"model": "m", "messages": PROMPT, "max_tokens": 16})
    body = resp.json()
    assert resp.status_code == 200 and body["choices"][0]["message"]["content"]
    assert body["meterline"]["charged_paise"] > 0
    async with await psycopg.AsyncConnection.connect(db_url) as conn:
        rows = await eventually(lambda: usage_rows(db_url))
        cur = await conn.execute("SELECT agent_id, tool FROM usage")
        assert len(rows) == 1 and await cur.fetchall() == [("a", "t")]


async def test_naive_mode_overdraws_where_reserve_mode_does_not(gateway, r, prefix):
    base, _ = gateway(mode="naive", primary=Faults(chunk_ms=10))
    await topup(base, "acme", 30)  # about three requests' worth
    results = await asyncio.gather(*(stream(base, max_tokens=64) for _ in range(20)))
    assert sum(s == 200 for s, _, _ in results) > 3
    assert int(await r.get(f"{prefix}avail:{{acme}}")) < 0


async def test_requests_must_name_a_customer_and_a_known_model(gateway):
    base, _ = gateway()
    async with httpx.AsyncClient() as c:
        resp = await c.post(f"{base}/v1/chat/completions", json={"model": "m", "messages": PROMPT})
        assert resp.status_code == 400
        resp = await c.post(f"{base}/v1/chat/completions", headers={"X-Customer-Id": "a"}, json={"model": "x", "messages": PROMPT})
        assert resp.status_code == 404
