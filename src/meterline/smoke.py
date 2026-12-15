"""Live-provider smoke test: the real gateway, LiteLLM and real free-tier providers.

Sends oasst1 prompts through the gateway with the live config, then forces a fallback by putting
an always-429 mock in front of the live fallback provider. Every upstream response is cached on
disk keyed by a hash of the request, so `--replay` reruns the same test with no network and no
keys (CI does this). Measures, per request, the gateway's prompt-token estimate against the
provider's reported usage, and the tokens billed against the tokens visible in the reply.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import time
from dataclasses import replace
from pathlib import Path

import httpx

from . import devservices
from .config import load
from .gateway import create_app
from .ledger import Ledger
from .mock_upstream import Faults, create_mock
from .prices import Deployment, prompt_bound
from .reserve import Wallet, connect
from .tokens import count_messages, count_text


def prompts(n: int) -> list[str]:
    rows = [json.loads(line) for line in Path("data/oasst1_pairs.jsonl").read_text().splitlines() if line.strip()]
    return [r["prompt"] for r in rows[:n]]


async def one(client: httpx.AsyncClient, base: str, customer: str, model: str, prompt: str, max_tokens: int) -> dict:
    messages = [{"role": "user", "content": prompt}]
    body = {"model": model, "messages": messages, "stream": True, "max_tokens": max_tokens}
    headers = {"X-Customer-Id": customer, "X-Agent-Id": "smoke"}
    t0, text, final, err = time.perf_counter(), "", None, None
    async with client.stream("POST", f"{base}/v1/chat/completions", headers=headers, json=body) as resp:
        if resp.status_code != 200:
            return {"status": resp.status_code, "error": (await resp.aread()).decode()[:300]}
        deployment, hold = resp.headers.get("x-meterline-deployment"), int(resp.headers["x-meterline-hold-paise"])
        async for line in resp.aiter_lines():
            if not line.startswith("data: ") or line == "data: [DONE]":
                continue
            ev = json.loads(line[6:])
            if "error" in ev:
                err = ev["error"]
            elif ev.get("usage"):
                final = ev
            elif ev["choices"]:
                text += ev["choices"][0]["delta"].get("content") or ""
    out = {"status": 200, "deployment": deployment, "hold_paise": hold, "seconds": round(time.perf_counter() - t0, 3),
           "est_prompt_tokens": count_messages(messages), "visible_completion_tokens": count_text(text), "error": err}
    if final:
        out["failed_attempts"] = final["meterline"].get("failed_attempts", [])
        out.update(reported_prompt_tokens=final["usage"]["prompt_tokens"],
                   reported_completion_tokens=final["usage"]["completion_tokens"],
                   charged_paise=final["meterline"]["charged_paise"])
    return out


async def scenario(cfg, customer: str, model: str, items: list[str], max_tokens: int, pause: float) -> tuple[list[dict], dict]:
    with devservices.ThreadServer(create_app(cfg)) as gw:
        async with httpx.AsyncClient(timeout=120) as c:
            resp = await c.post(f"{gw.url}/v1/wallets/{customer}/topups", json={"amount_paise": 100_000, "topup_id": "smoke"})
            resp.raise_for_status()
            rows = []
            for p in items:  # one at a time: free tiers rate-limit bursts
                rows.append(await one(c, gw.url, customer, model, p, max_tokens))
                keys = ("status", "deployment", "est_prompt_tokens", "reported_prompt_tokens", "reported_completion_tokens")
                print(json.dumps({k: rows[-1].get(k) for k in keys}), flush=True)
                if not cfg.cache_only:
                    await asyncio.sleep(pause)
            health = (await c.get(f"{gw.url}/healthz")).json()
    return rows, health


async def books(cfg, customer: str) -> dict:
    led, r = await Ledger.connect(cfg.database_url), connect(cfg.redis_url)
    try:
        w = await Wallet(r, cfg.prefix).balance(customer)
        bal = await led.balance(customer)
        return {"ledger_balance_paise": bal, **w, "drift_paise": w["available_paise"] + w["held_paise"] - bal,
                "trial_balance_paise": await led.trial_balance()}
    finally:
        await led.close()
        await r.aclose()


def summarise(rows: list[dict], cfg, model_name: str, max_tokens: int) -> dict:
    ok = [r for r in rows if r.get("reported_prompt_tokens")]
    model = cfg.models[model_name]

    def bound(r, overhead):
        return prompt_bound(r["est_prompt_tokens"], cfg.prompt_margin, cfg.prompt_pad) + overhead

    def gap(r):
        return r["reported_prompt_tokens"] - r["est_prompt_tokens"]

    def covered(rs, overhead):
        return f"{sum(r['reported_prompt_tokens'] <= bound(r, overhead) for r in rs)}/{len(rs)}"

    per_dep: dict[str, dict] = {}
    for dep in dict.fromkeys(r["deployment"] for r in ok):
        rs = [r for r in ok if r["deployment"] == dep]
        # Calibrate a constant per-deployment prompt overhead on the first half; check the bound on the second.
        calib, held_out = rs[: len(rs) // 2], rs[len(rs) // 2:]
        overhead = max(0, max(map(gap, calib))) if calib else None
        rel = [gap(r) / r["reported_prompt_tokens"] for r in rs]
        per_dep[dep] = {
            "requests": len(rs),
            "prompt_reported_minus_estimate_tokens": sorted(map(gap, rs)),
            "prompt_relative_error": {"mean": round(sum(rel) / len(rel), 4), "min": round(min(rel), 4), "max": round(max(rel), 4)},
            "bound_covers_reported_prompt_without_overhead": covered(rs, 0),
            "calibrated_overhead_from_first_half": overhead,
            "bound_with_overhead_covers_second_half": None if overhead is None else covered(held_out, overhead),
            "completion_above_max_tokens": sum(r["reported_completion_tokens"] > max_tokens for r in rs),
            "billed_completion_tokens": sum(r["reported_completion_tokens"] for r in rs),
            "visible_completion_tokens": sum(r["visible_completion_tokens"] for r in rs),
            "charged_paise": sum(r["charged_paise"] for r in rs),
            "held_paise": sum(r["hold_paise"] for r in rs),
        }
    priced_right = all(r["charged_paise"] == model.price(r["reported_prompt_tokens"], r["reported_completion_tokens"]) for r in ok)
    return {"requests": len(rows), "with_usage": len(ok), "errors": [r for r in rows if r.get("status") != 200 or r.get("error")],
            "charged_matches_reported_usage": priced_right, "per_deployment": per_dep}


async def run(args) -> dict:
    with contextlib.ExitStack() as stack:
        pg = os.environ.get("DATABASE_URL") or stack.enter_context(devservices.postgres())
        rd = os.environ.get("REDIS_URL") or stack.enter_context(devservices.redis())
        base = load(args.config, database_url=pg, redis_url=rd, prefix=f"smoke{int(time.time())}:",
                    cache_dir=args.cache, cache_only=args.replay)
        name = next(iter(base.models))
        model = base.models[name]
        items = prompts(args.n)

        print("== primary path", flush=True)
        rows, health = await scenario(base, "smoke", name, items, args.max_tokens, args.pause)

        print("== forced fallback: an always-429 mock in front of the live fallback", flush=True)
        with devservices.ThreadServer(create_mock(0, Faults(p429=1.0))) as mock:
            bad = Deployment("mock-429", "openai/always-429", 0, 0, api_base=f"{mock.url}/v1")
            fb_cfg = replace(base, models={name: replace(model, deployments=(bad, model.deployments[1]))}, prefix=base.prefix + "fb:")
            fb_rows, fb_health = await scenario(fb_cfg, "smoke-fallback", name, items[: args.n_fallback], args.max_tokens, args.pause)
        return {
            "when": time.strftime("%Y-%m-%d %H:%M:%S %z"), "replay": args.replay, "config": args.config, "model": name,
            "deployments": {d.name: d.litellm_model for d in model.deployments}, "max_tokens": args.max_tokens,
            "primary": {"summary": summarise(rows, base, name, args.max_tokens), "breakers": health["breakers"],
                        "books": await books(base, "smoke"), "rows": rows},
            "fallback": {"summary": summarise(fb_rows, fb_cfg, name, args.max_tokens), "breakers": fb_health["breakers"],
                         "books": await books(fb_cfg, "smoke-fallback"), "rows": fb_rows},
        }


ACCOUNT_ID = re.compile(r"org_[a-z0-9]+")


def redact(text: str) -> str:
    """Provider error messages can name our account (Groq's 429s include the organisation id)."""
    return ACCOUNT_ID.sub("org_<redacted>", text)


def main(args) -> None:
    result = asyncio.run(run(args))
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(redact(json.dumps(result, indent=1)))
    print(json.dumps({k: {**result[k]["summary"], "books": result[k]["books"]} for k in ("primary", "fallback")}, indent=1))
