"""meterline command line."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from datetime import datetime


def _ts(s: str | None):
    return datetime.fromisoformat(s) if s else None


def _cfg(args):
    from . import config
    return config.load(args.config, mode=getattr(args, "mode", None), redis_url=os.environ.get("REDIS_URL"),
                       database_url=os.environ.get("DATABASE_URL"))


def cmd_serve(args):
    import uvicorn

    from .gateway import create_app
    uvicorn.run(create_app(_cfg(args)), host=args.host, port=args.port, log_level=args.log_level)


def cmd_mock(args):
    import uvicorn

    from .mock_upstream import Faults, create_mock
    faults = Faults(p429=args.p429, p500=args.p500, p_disconnect=args.p_disconnect, p_slow=args.p_slow,
                    ttft_ms=args.ttft_ms, chunk_ms=args.chunk_ms)
    uvicorn.run(create_mock(args.seed, faults, args.dataset), host=args.host, port=args.port, log_level="critical")


async def _ledger(args):
    from .ledger import Ledger
    led = await Ledger.connect(_cfg(args).database_url)
    await led.migrate()
    return led


def cmd_topup(args):
    from .reserve import Wallet, connect

    async def run():
        cfg, led = _cfg(args), await _ledger(args)
        topup_id = args.id or f"cli-{datetime.now().isoformat()}"
        await led.topup(args.customer, topup_id, args.amount_paise)
        r = connect(cfg.redis_url)
        status, avail = await Wallet(r, cfg.prefix).topup(args.customer, topup_id, args.amount_paise)
        print(json.dumps({"topup_id": topup_id, "redis": status, "available_paise": avail,
                          "ledger_balance_paise": await led.balance(args.customer)}))
        await r.aclose()
        await led.close()
    asyncio.run(run())


def cmd_reconcile(args):
    from .ledger import drain_outbox
    from .reserve import Wallet, connect

    async def run():
        cfg, led = _cfg(args), await _ledger(args)
        r = connect(cfg.redis_url)
        w = Wallet(r, cfg.prefix)
        await drain_outbox(r, w.k, led, batch=1_000_000)
        cur = await led.conn.execute("SELECT substr(name, 8) FROM accounts WHERE name LIKE 'wallet:%' ORDER BY 1")
        drift = 0
        for (customer,) in await cur.fetchall():
            b = await w.balance(customer)
            ledger_bal = await led.balance(customer)
            d = b["available_paise"] + b["held_paise"] - ledger_bal
            drift += abs(d)
            print(json.dumps({"customer_id": customer, "ledger_paise": ledger_bal, **b, "drift_paise": d}))
        print(json.dumps({"trial_balance_paise": await led.trial_balance(), "total_drift_paise": drift}))
        await r.aclose()
        await led.close()
        return drift
    sys.exit(1 if asyncio.run(run()) else 0)


def cmd_report(args):
    from .attribution import invoice, margin_report

    async def run():
        led = await _ledger(args)
        if args.invoice:
            out = await invoice(led.conn, args.invoice, _ts(args.since), _ts(args.until))
        else:
            out = await margin_report(led.conn, _ts(args.since), _ts(args.until))
        print(json.dumps(out, indent=2, default=str))
        await led.close()
    asyncio.run(run())


def cmd_loadtest(args):
    from .loadtest import main as loadtest_main
    loadtest_main(args)


def cmd_smoke(args):
    from .smoke import main as smoke_main
    smoke_main(args)


def cmd_mcp(args):
    from .mcp import serve
    asyncio.run(serve(_cfg(args).database_url))


SCRATCH = "results/tmp"  # gitignored: quick and replayed runs land here, never over the committed results


def default_out(args) -> None:
    """Fill in --out when it was not given. Only a full load test or a live smoke run writes to results/."""
    if args.cmd == "loadtest" and args.out is None:
        args.out = SCRATCH if args.quick else "results"
    elif args.cmd == "smoke" and args.out is None:
        args.out = f"{SCRATCH}/smoke-replay.json" if args.replay else "results/smoke.json"


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="meterline", description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)

    def with_config(sp):
        sp.add_argument("--config", default=os.environ.get("METERLINE_CONFIG", "examples/mock.toml"))
        return sp

    s = with_config(sub.add_parser("serve", help="run the gateway"))
    s.add_argument("--mode", choices=["reserve", "naive", "off"])
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8080)
    s.add_argument("--log-level", default="warning")
    s.set_defaults(fn=cmd_serve)

    s = sub.add_parser("mock", help="run the mock upstream provider")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=9100)
    s.add_argument("--seed", type=int, default=0)
    s.add_argument("--dataset", default="data/oasst1_pairs.jsonl")
    for name, default in (("p429", 0.0), ("p500", 0.0), ("p-disconnect", 0.0), ("p-slow", 0.0), ("ttft-ms", 80.0), ("chunk-ms", 12.0)):
        s.add_argument(f"--{name}", type=float, default=default)
    s.set_defaults(fn=cmd_mock)

    s = with_config(sub.add_parser("topup", help="add prepaid balance (ledger first, then Redis; safe to re-run with the same --id)"))
    s.add_argument("customer")
    s.add_argument("amount_paise", type=int)
    s.add_argument("--id")
    s.set_defaults(fn=cmd_topup)

    s = with_config(sub.add_parser("reconcile", help="drain the outbox, then compare Redis with the ledger per customer"))
    s.set_defaults(fn=cmd_reconcile)

    s = with_config(sub.add_parser("report", help="per-customer margin report, or --invoice CUSTOMER"))
    s.add_argument("--invoice")
    s.add_argument("--since")
    s.add_argument("--until")
    s.set_defaults(fn=cmd_report)

    s = sub.add_parser("loadtest", help="run the concurrency experiments against the mock upstream")
    s.add_argument("experiment", choices=["overdraw", "faults", "latency", "overhead", "all"])
    s.add_argument("--out", help=f"directory for the JSON (default: results, or {SCRATCH} with --quick)")
    s.add_argument("--seeds", type=int, default=5)
    s.add_argument("--quick", action="store_true", help=f"small sizes, for CI; writes to {SCRATCH} unless --out is given")
    s.set_defaults(fn=cmd_loadtest)

    s = sub.add_parser("smoke", help="live-provider integration test (needs API keys; responses cached on disk)")
    s.add_argument("--config", default="examples/live.toml")
    s.add_argument("--n", type=int, default=20)
    s.add_argument("--cache", default="data/live_cache")
    s.add_argument("--out", help=f"default: results/smoke.json, or {SCRATCH}/smoke-replay.json with --replay")
    s.add_argument("--replay", action="store_true", help="use only cached responses (no network, no keys)")
    s.add_argument("--n-fallback", type=int, default=5)
    s.add_argument("--max-tokens", type=int, default=512)
    s.add_argument("--pause", type=float, default=3.0, help="seconds between live requests (free-tier rate limits)")
    s.set_defaults(fn=cmd_smoke)

    s = with_config(sub.add_parser("mcp", help="read-only MCP server (stdio) exposing per-customer usage"))
    s.set_defaults(fn=cmd_mcp)

    return p


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    default_out(args)
    args.fn(args)


if __name__ == "__main__":
    main()
