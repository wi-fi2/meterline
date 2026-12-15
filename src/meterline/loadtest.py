"""Load tests against the mock upstream: overdraw, faults and latency.

Each run starts its own mock provider and gateway as subprocesses (one core each), against a fresh
Postgres database and a fresh Redis key prefix, and drives them from this process.

- overdraw: N streaming requests fired at once at a balance that covers the first M of them
  (priced at the usage the mock will report). Compares naive check-then-charge with reserve-and-settle.
- faults:   upstream 429/500, mid-stream upstream drops, slow streams; clients that disconnect,
  send duplicates concurrently, and retry with the same Idempotency-Key.
- latency:  time to first token and to the last byte with metering off, naive and reserve.

Everything is seeded; results go to <out>/*.json.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import random
import subprocess
import sys
import tempfile
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path

import httpx
import psycopg

from . import devservices
from .config import load
from .reserve import Keys, connect
from .tokens import count_messages, split_tokens

DATASET = Path("data/oasst1_pairs.jsonl")
MODEL = "mock-large"


@dataclass
class Req:
    idx: int
    prompt: str
    max_tokens: int
    key: str
    behaviour: str = "normal"   # normal | duplicate | retry_after | abort_then_retry
    customer: str = "acme"


@dataclass
class Result:
    idx: int
    key: str
    behaviour: str
    status: int = 0
    ttft_s: float | None = None
    total_s: float | None = None
    completed: bool = False
    charged: int | None = None
    replayed: bool = False
    tries: int = 0
    error: str = ""
    statuses: list = field(default_factory=list)
    timing: dict = field(default_factory=dict)


def pairs() -> list[dict]:
    return [json.loads(line) for line in DATASET.read_text().splitlines() if line.strip()]


def planned_price(model, prompt: str, reply: str, max_tokens: int) -> int:
    """The price the mock's reported usage will produce: the mock and this use the same tokenizer."""
    p = count_messages([{"role": "user", "content": prompt}])
    budget, c = max_tokens, 0
    for _, n in split_tokens(reply):
        if budget - n < 0:
            break
        budget, c = budget - n, c + n
    return model.price(p, c)


# ---------------------------------------------------------------- processes

class Stack:
    """A mock upstream and a gateway in subprocesses, for one run."""

    def __init__(self, pg_url: str, redis_url: str, mode: str, faults: dict, seed: int, workdir: Path):
        self.pg_url, self.redis_url, self.mode, self.faults, self.seed, self.dir = pg_url, redis_url, mode, faults, seed, workdir
        self.mock_port, self.gw_port = devservices.free_port(), devservices.free_port()
        self.prefix = f"lt{uuid.uuid4().hex[:8]}:"
        self.db = f"lt_{uuid.uuid4().hex[:10]}"
        self.procs: list[subprocess.Popen] = []

    @property
    def db_url(self) -> str:
        return self.pg_url.rsplit("/", 1)[0] + "/" + self.db

    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self.gw_port}"

    @property
    def mock(self) -> str:
        return f"http://127.0.0.1:{self.mock_port}"

    async def __aenter__(self):
        with psycopg.connect(self.pg_url, autocommit=True) as c:
            c.execute(f"CREATE DATABASE {self.db}")
        cfg = Path("examples/mock.toml").read_text().replace("127.0.0.1:9100", f"127.0.0.1:{self.mock_port}")
        cfg_path = self.dir / f"{self.prefix[:-1]}.toml"
        cfg_path.write_text(cfg)
        fault_args = [a for k, v in self.faults.items() for a in (f"--{k}", str(v))]
        py = sys.executable
        log = open(self.dir / f"{self.prefix[:-1]}.log", "w")  # noqa: SIM115 - closed with the process
        self.procs.append(subprocess.Popen([py, "-m", "meterline", "mock", "--port", str(self.mock_port), "--seed", str(self.seed),
                                            "--dataset", str(DATASET), *fault_args], stdout=log, stderr=subprocess.STDOUT))
        env = dict(os.environ, DATABASE_URL=self.db_url, REDIS_URL=self.redis_url, METERLINE_PREFIX=self.prefix)
        self.procs.append(subprocess.Popen([py, "-m", "meterline", "serve", "--config", str(cfg_path), "--mode", self.mode,
                                            "--port", str(self.gw_port)], env=env, stdout=log, stderr=subprocess.STDOUT))
        async with httpx.AsyncClient() as c:
            for url in (f"{self.mock}/mock/calls", f"{self.base}/healthz"):
                for _ in range(300):
                    with contextlib.suppress(httpx.HTTPError):
                        if (await c.get(url)).status_code == 200:
                            break
                    await asyncio.sleep(0.1)
                else:
                    raise RuntimeError(f"{url} did not come up; see {log.name}")
        return self

    async def topup(self, customer: str, amount: int) -> None:
        async with httpx.AsyncClient() as c:
            resp = await c.post(f"{self.base}/v1/wallets/{customer}/topups", json={"amount_paise": amount, "topup_id": "seed"})
            resp.raise_for_status()

    async def settle_down(self, timeout: float = 60) -> None:
        """Wait until every hold is settled and every usage record is in Postgres."""
        if self.mode == "off":
            return
        r, k = connect(self.redis_url), Keys(self.prefix)
        end = time.time() + timeout
        try:
            while time.time() < end:
                holds = sum([await r.hlen(key) for key in await r.keys(f"{self.prefix}holds:*")])
                if holds == 0 and await r.llen(k.outbox) == 0 and await r.llen(k.processing) == 0:
                    return
                await asyncio.sleep(0.1)
            raise TimeoutError("holds or outbox did not drain")
        finally:
            await r.aclose()

    async def provider_calls(self) -> list[dict]:
        async with httpx.AsyncClient() as c:
            return (await c.get(f"{self.mock}/mock/calls")).json()

    async def __aexit__(self, *exc):
        for p in reversed(self.procs):
            p.terminate()
            p.wait(15)


# ---------------------------------------------------------------- client

async def send(client: httpx.AsyncClient, base: str, req: Req, abort_after: int | None = None) -> tuple[int, dict]:
    """One streaming request. Returns (status, info) where info has timings, text, usage, charge."""
    headers = {"X-Customer-Id": req.customer, "Idempotency-Key": req.key, "X-Agent-Id": f"agent-{req.idx % 3}", "X-Tool": "chat"}
    body = {"model": MODEL, "messages": [{"role": "user", "content": req.prompt}], "stream": True, "max_tokens": req.max_tokens}
    t0 = time.perf_counter()
    info: dict = {"ttft": None, "text": "", "final": None, "replayed": False, "error": None}
    async with client.stream("POST", f"{base}/v1/chat/completions", json=body, headers=headers) as resp:
        if resp.status_code != 200:
            await resp.aread()
            info["total"] = time.perf_counter() - t0
            return resp.status_code, info
        info["replayed"] = resp.headers.get("x-meterline-replayed") == "true"
        deltas = 0
        async for line in resp.aiter_lines():
            if not line.startswith("data: ") or line == "data: [DONE]":
                continue
            ev = json.loads(line[6:])
            if "error" in ev:
                info["error"] = ev["error"]
            elif ev.get("usage"):
                info["final"] = ev
            elif ev["choices"] and ev["choices"][0]["delta"].get("content"):
                if info["ttft"] is None:
                    info["ttft"] = time.perf_counter() - t0
                info["text"] += ev["choices"][0]["delta"]["content"]
                deltas += 1
                if abort_after is not None and deltas >= abort_after:
                    info["aborted"] = True
                    break
    info["total"] = time.perf_counter() - t0
    return 200, info


async def drive(client: httpx.AsyncClient, base: str, req: Req, rng: random.Random) -> list[Result]:
    """Play one logical request with its client behaviour, retrying the way a careful client would."""

    async def attempt_until_answered(abort_after=None) -> Result:
        res = Result(req.idx, req.key, req.behaviour)
        for _ in range(8):
            res.tries += 1
            try:
                status, info = await send(client, base, req, abort_after)
            except httpx.HTTPError as e:
                res.statuses.append("exc")
                res.error = type(e).__name__
                await asyncio.sleep(0.1)
                continue
            res.statuses.append(status)
            res.status = status
            if status == 200 and info.get("aborted"):
                res.error = "client_aborted"
                return res
            if status == 200 and info["final"] is not None:
                res.ttft_s, res.total_s, res.completed = info["ttft"], info["total"], True
                res.charged = info["final"].get("meterline", {}).get("charged_paise")
                res.timing = info["final"].get("meterline", {}).get("timing_ms", {})
                res.replayed = info["replayed"]
                return res
            if status in (402, 400, 404):
                return res
            # 409 (duplicate in flight), 429/502 (upstream), or a stream that ended in an error event
            res.error = (info.get("error") or {}).get("type", str(status))
            await asyncio.sleep(0.25 if status == 409 else 0.05)
        return res

    if req.behaviour == "duplicate":
        a, b = await asyncio.gather(attempt_until_answered(), attempt_until_answered())
        return [a, b]
    if req.behaviour == "retry_after":
        first = await attempt_until_answered()
        return [first, await attempt_until_answered()] if first.completed else [first]
    if req.behaviour == "abort_then_retry":
        first = await attempt_until_answered(abort_after=rng.randint(1, 4))
        return [first, await attempt_until_answered()]
    return [await attempt_until_answered()]


async def run_requests(base: str, reqs: list[Req], concurrency: int, seed: int) -> list[Result]:
    sem = asyncio.Semaphore(concurrency)
    limits = httpx.Limits(max_connections=concurrency * 3, max_keepalive_connections=concurrency * 3)
    async with httpx.AsyncClient(timeout=httpx.Timeout(120), limits=limits) as client:
        async def one(req):
            async with sem:
                return await drive(client, base, req, random.Random(f"{seed}:{req.idx}"))
        return [r for rs in await asyncio.gather(*(one(q) for q in reqs)) for r in rs]


# ---------------------------------------------------------------- ledger checks

async def books(db_url: str, customer: str) -> dict:
    async with await psycopg.AsyncConnection.connect(db_url) as conn:
        async def one(sql, *a):
            return int((await (await conn.execute(sql, a)).fetchone())[0])
        cur = await conn.execute("""SELECT idempotency_key, count(*) FILTER (WHERE status = 'completed' AND charged_paise > 0)
                                    FROM usage GROUP BY 1""")
        rows = await cur.fetchall()
        return {
            "ledger_balance_paise": await one("""SELECT -coalesce(sum(p.amount), 0) FROM postings p
                                                 JOIN accounts a ON a.id = p.account_id WHERE a.name = %s""", f"wallet:{customer}"),
            "trial_balance_paise": await one("SELECT coalesce(sum(amount), 0) FROM postings"),
            "charged_paise": await one("SELECT coalesce(sum(charged_paise), 0) FROM usage"),
            "cost_paise": await one("SELECT coalesce(sum(cost_paise), 0) FROM usage"),
            "uncollected_paise": await one("SELECT coalesce(sum(uncollected_paise), 0) FROM usage"),
            "charges_overdrawing": await one("SELECT count(*) FROM usage WHERE charged_paise > 0 AND avail_after < 0"),
            "attempts_by_status": dict(await (await conn.execute("SELECT status, count(*) FROM usage GROUP BY 1")).fetchall()),
            "completed_charges": await one("SELECT count(*) FROM usage WHERE status = 'completed' AND charged_paise > 0"),
            "keys_charged_twice_or_more": sum(1 for _, n in rows if n > 1),
            "extra_completed_charges": sum(n - 1 for _, n in rows if n > 1),
        }


async def redis_state(redis_url: str, prefix: str, customer: str) -> dict:
    r, k = connect(redis_url), Keys(prefix)
    try:
        avail = int(await r.get(k.avail(customer)) or 0)
        held = sum(int(v) for v in (await r.hgetall(k.holds(customer))).values())
        return {"redis_available_paise": avail, "redis_held_paise": held}
    finally:
        await r.aclose()


# ---------------------------------------------------------------- experiments

def requests_for(seed: int, n: int, max_tokens: int, data: list[dict], behaviours: dict[str, float] | None = None) -> list[Req]:
    rng = random.Random(seed)
    out = []
    for i in range(n):
        pair = rng.choice(data)
        roll, behaviour, acc = rng.random(), "normal", 0.0
        for name, p in (behaviours or {}).items():
            acc += p
            if roll < acc:
                behaviour = name
                break
        out.append(Req(i, pair["prompt"], max_tokens, f"s{seed}-r{i}", behaviour))
    return out


async def overdraw(pg: str, rd: str, out: Path, seeds: int, n: int, m: int, max_tokens: int, work: Path) -> dict:
    cfg = load("examples/mock.toml")
    model, data = cfg.models[MODEL], pairs()
    replies = {d["prompt"]: d["reply"] for d in data}
    runs = []
    for seed in range(seeds):
        reqs = requests_for(seed, n, max_tokens, data)
        planned = [planned_price(model, q.prompt, replies[q.prompt], max_tokens) for q in reqs]
        balance = sum(planned[:m])
        for mode in ("naive", "reserve"):
            async with Stack(pg, rd, mode, {}, seed, work) as st:
                await st.topup("acme", balance)
                t0 = time.perf_counter()
                results = await run_requests(st.base, reqs, concurrency=n, seed=seed)
                wall = time.perf_counter() - t0
                await st.settle_down()
                b = await books(st.db_url, "acme")
                rs = await redis_state(rd, st.prefix, "acme")
            run = {"seed": seed, "mode": mode, "n": n, "m": m, "max_tokens": max_tokens, "balance_paise": balance,
                   "planned_total_paise": sum(planned), "served": sum(r.completed for r in results),
                   "refused_402": sum(r.status == 402 for r in results), "wall_s": round(wall, 3),
                   "overdrawn_paise": max(0, -b["ledger_balance_paise"]), "unspent_paise": max(0, b["ledger_balance_paise"]),
                   **b, **rs}
            print(json.dumps({k: run[k] for k in ("seed", "mode", "served", "refused_402", "charges_overdrawing", "overdrawn_paise",
                                                  "unspent_paise")}), flush=True)
            runs.append(run)
    return {"experiment": "overdraw", "runs": runs}


FAULTS = {"p429": 0.05, "p500": 0.05, "p-disconnect": 0.03, "p-slow": 0.05}
BEHAVIOURS = {"duplicate": 0.10, "retry_after": 0.05, "abort_then_retry": 0.05}


async def faults(pg: str, rd: str, out: Path, seeds: int, n: int, max_tokens: int, work: Path) -> dict:
    cfg = load("examples/mock.toml")
    model, data = cfg.models[MODEL], pairs()
    replies = {d["prompt"]: d["reply"] for d in data}
    runs = []
    for seed in range(seeds):
        reqs = requests_for(1000 + seed, n, max_tokens, data, BEHAVIOURS)
        planned = {"ample": 0, "tight": 0}
        for q in reqs:  # half the traffic has money to spare (isolates retries), half runs out (cutoffs under faults)
            q.customer = "ample" if q.idx % 2 else "tight"
            planned[q.customer] += planned_price(model, q.prompt, replies[q.prompt], max_tokens)
        balances = {"ample": 10 * planned["ample"], "tight": planned["tight"] // 2}
        for mode in ("naive", "reserve"):
            async with Stack(pg, rd, mode, FAULTS, seed, work) as st:
                for customer, amount in balances.items():
                    await st.topup(customer, amount)
                results = await run_requests(st.base, reqs, concurrency=40, seed=seed)
                await st.settle_down()
                per_customer = {}
                for customer in balances:
                    b = await books(st.db_url, customer)
                    rs = await redis_state(rd, st.prefix, customer)
                    per_customer[customer] = {"balance_paise": balances[customer], "planned_paise": planned[customer],
                                              "ledger_balance_paise": b["ledger_balance_paise"],
                                              "overdrawn_paise": max(0, -b["ledger_balance_paise"]),
                                              "redis_ledger_drift_paise": rs["redis_available_paise"] + rs["redis_held_paise"]
                                              - b["ledger_balance_paise"], **rs}
                b = await books(st.db_url, "tight")
                calls = await st.provider_calls()
            provider = {s: sum(c["status"] == s for c in calls) for s in sorted({c["status"] for c in calls})}
            b.pop("ledger_balance_paise")
            run = {"seed": seed, "mode": mode, "n_logical": n, "client_attempts": sum(r.tries for r in results),
                   "behaviours": {k: sum(q.behaviour == k for q in reqs) for k in ["normal", *BEHAVIOURS]},
                   "responses_completed": sum(r.completed for r in results), "replayed": sum(r.replayed for r in results),
                   "refused_402": sum(r.status == 402 for r in results),
                   "gave_up": sum(not r.completed and r.status != 402 and r.error != "client_aborted" for r in results),
                   "provider_calls": provider, "customers": per_customer, **b,
                   "unanswered": [asdict(r) for r in results if not r.completed and r.status != 402 and r.error != "client_aborted"]}
            print(json.dumps({"seed": seed, "mode": mode, "completed": run["responses_completed"],
                              "keys_charged_twice": run["keys_charged_twice_or_more"], "overdrawing": run["charges_overdrawing"],
                              "overdrawn": {c: v["overdrawn_paise"] for c, v in per_customer.items()},
                              "drift": {c: v["redis_ledger_drift_paise"] for c, v in per_customer.items()}}), flush=True)
            runs.append(run)
    return {"experiment": "faults", "faults": FAULTS, "behaviours": BEHAVIOURS, "runs": runs}


def pct(xs: list[float], q: float) -> float:
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * len(xs)))]


def bootstrap_diff(a: dict, b: dict, q: float, n_boot: int = 2000, seed: int = 0) -> tuple[float, float, float]:
    """Percentile-q of b minus percentile-q of a over the same requests, with a 95% paired bootstrap
    interval: each resample draws request ids and takes both modes' timings for those ids."""
    ids = sorted(set(a) & set(b))
    rng = random.Random(seed)
    diffs = []
    for _ in range(n_boot):
        sample = rng.choices(ids, k=len(ids))
        diffs.append(pct([b[i] for i in sample], q) - pct([a[i] for i in sample], q))
    diffs.sort()
    return pct([b[i] for i in ids], q) - pct([a[i] for i in ids], q), diffs[int(0.025 * n_boot)], diffs[int(0.975 * n_boot)]


async def latency(pg: str, rd: str, out: Path, rounds: int, n: int, concurrency: int, max_tokens: int, work: Path) -> dict:
    data = pairs()
    modes = ["off", "naive", "reserve"]
    per_mode: dict[str, list[dict]] = {m: [] for m in modes}
    for rnd in range(rounds):
        order = modes[rnd % 3:] + modes[:rnd % 3]  # rotate so no mode always runs first
        for mode in order:
            reqs = requests_for(2000 + rnd, n, max_tokens, data)
            async with Stack(pg, rd, mode, {}, rnd, work) as st:
                if mode != "off":
                    await st.topup("acme", 10**12)
                await run_requests(st.base, requests_for(9999, 20, max_tokens, data), concurrency, 0)  # warm-up
                results = await run_requests(st.base, reqs, concurrency, rnd)
                await st.settle_down()
            ok = [r for r in results if r.completed]
            per_mode[mode] += [{"round": rnd, "idx": r.idx, "ttft_s": round(r.ttft_s, 5), "total_s": round(r.total_s, 5),
                                "timing_ms": r.timing} for r in ok]
            print(json.dumps({"round": rnd, "mode": mode, "ok": len(ok),
                              "p95_ttft_ms": round(1000 * pct([r.ttft_s for r in ok], .95), 1),
                              "p95_total_ms": round(1000 * pct([r.total_s for r in ok], .95), 1)}), flush=True)
    summary = {}
    for mode in modes:
        t = [x["ttft_s"] for x in per_mode[mode]]
        tot = [x["total_s"] for x in per_mode[mode]]
        summary[mode] = {"requests": len(t), **{f"{k}_{name}_ms": round(1000 * pct(v, q), 2)
                                                 for name, v in (("ttft", t), ("total", tot)) for k, q in (("p50", .5), ("p95", .95))}}
    for mode in ("naive", "reserve"):
        # Server-side time spent metering, measured inside the gateway: before the upstream call
        # (adds to time to first token) and after the stream (adds to time to last byte).
        before = [sum(v for k, v in x["timing_ms"].items() if k in ("estimate_ms", "reserve_ms", "check_ms")) for x in per_mode[mode]]
        after = [sum(v for k, v in x["timing_ms"].items() if k in ("settle_ms", "charge_ms")) for x in per_mode[mode]]
        summary[mode]["server_metering_before_upstream_ms"] = {"p50": round(pct(before, .5), 3), "p95": round(pct(before, .95), 3),
                                                               "p99": round(pct(before, .99), 3)}
        summary[mode]["server_metering_after_stream_ms"] = {"p50": round(pct(after, .5), 3), "p95": round(pct(after, .95), 3),
                                                            "p99": round(pct(after, .99), 3)}
        for metric in ("ttft_s", "total_s"):
            for q in (.5, .95):
                off, this = ({(x["round"], x["idx"]): x[metric] for x in per_mode[m]} for m in ("off", mode))
                d, lo, hi = bootstrap_diff(off, this, q)
                summary[mode][f"added_p{int(q * 100)}_{metric[:-2]}_ms"] = [round(1000 * v, 2) for v in (d, lo, hi)]
    return {"experiment": "latency", "rounds": rounds, "n_per_round": n, "concurrency": concurrency, "max_tokens": max_tokens,
            "summary": summary, "per_request": per_mode}


async def overhead(pg: str, rd: str, n: int, concurrency_levels=(1, 20)) -> dict:
    """The metering steps alone, in this process, with no streams competing for the event loop:
    estimate + hold price, reserve (one Redis script), settle (one Redis script), and the ledger
    write the drainer does later (one Postgres transaction)."""
    from .ledger import Ledger, drain_outbox
    from .reserve import Wallet
    cfg = load("examples/mock.toml")
    model, data = cfg.models[MODEL], pairs()
    db = f"oh_{uuid.uuid4().hex[:10]}"
    with psycopg.connect(pg, autocommit=True) as c:
        c.execute(f"CREATE DATABASE {db}")
    led = await Ledger.connect(pg.rsplit("/", 1)[0] + "/" + db)
    await led.migrate()
    r = connect(rd)
    out = {}
    for conc in concurrency_levels:
        w = Wallet(r, f"oh{uuid.uuid4().hex[:6]}:")
        await w.topup("acme", "seed", 10**12)
        times: dict[str, list[float]] = {"estimate_ms": [], "reserve_ms": [], "settle_ms": []}
        sem = asyncio.Semaphore(conc)

        async def one(i, w=w, sem=sem, times=times, conc=conc):
            async with sem:
                msgs = [{"role": "user", "content": data[i % len(data)]["prompt"]}]
                t0 = time.perf_counter()
                est = count_messages(msgs)
                hold = model.hold(est, 256, cfg.prompt_margin, cfg.prompt_pad)
                t1 = time.perf_counter()
                await w.reserve("acme", f"a{i}", hold, f"k{i}")
                t2 = time.perf_counter()
                rec = {"attempt_id": f"{conc}-{i}", "customer_id": "acme", "model": MODEL, "status": "completed",
                       "prompt_tokens": est, "completion_tokens": 200, "cost_paise": 10}
                response = {"choices": [{"message": {"content": "x" * 800}}]}
                await w.settle("acme", f"a{i}", model.price(est, 200), rec, f"k{i}", response)
                t3 = time.perf_counter()
                for k, a, b in (("estimate_ms", t0, t1), ("reserve_ms", t1, t2), ("settle_ms", t2, t3)):
                    times[k].append(1000 * (b - a))

        await asyncio.gather(*(one(i) for i in range(n)))
        t0 = time.perf_counter()
        written = await drain_outbox(r, w.k, led, batch=n)
        ledger_ms = 1000 * (time.perf_counter() - t0) / max(written, 1)
        out[f"concurrency_{conc}"] = {k: {"p50": round(pct(v, .5), 3), "p95": round(pct(v, .95), 3), "p99": round(pct(v, .99), 3)}
                                      for k, v in times.items()}
        out[f"concurrency_{conc}"]["ledger_write_ms_mean"] = round(ledger_ms, 3)
        print(json.dumps({"concurrency": conc, **out[f"concurrency_{conc}"]}), flush=True)
    await led.close()
    await r.aclose()
    return {"experiment": "overhead", "n": n, "results": out}


async def run(args) -> None:
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    with contextlib.ExitStack() as stack:
        work = Path(stack.enter_context(tempfile.TemporaryDirectory(prefix="ml-lt-")))  # configs and process logs
        pg = os.environ.get("DATABASE_URL") or stack.enter_context(devservices.postgres())
        rd = os.environ.get("REDIS_URL") or stack.enter_context(devservices.redis())
        q = args.quick
        todo = ["overdraw", "faults", "latency", "overhead"] if args.experiment == "all" else [args.experiment]
        for name in todo:
            t0 = time.time()
            if name == "overdraw":
                res = await overdraw(pg, rd, out, 1 if q else args.seeds, 40 if q else 200, 10 if q else 50, 256, work)
            elif name == "faults":
                res = await faults(pg, rd, out, 1 if q else args.seeds, 60 if q else 400, 256, work)
            elif name == "overhead":
                res = await overhead(pg, rd, 200 if q else 2000)
            else:
                res = await latency(pg, rd, out, 1 if q else args.seeds, 60 if q else 300, 20, 128, work)
            res["wall_s"] = round(time.time() - t0, 1)
            res["python"] = sys.version.split()[0]
            (out / f"{name}.json").write_text(json.dumps(res, indent=1, default=lambda o: asdict(o)))
            print(f"wrote {out / f'{name}.json'} in {res['wall_s']}s", flush=True)


def main(args) -> None:
    asyncio.run(run(args))
