"""Turn results/*.json into results/summary.md: the tables the README quotes.

Across seeds: mean and [min, max] of the per-seed values. No pooled confidence bounds: the seeds
are few and the requests within a seed are not independent.
"""

import json
from pathlib import Path

R = Path("results")


def agg(xs) -> str:
    xs = list(xs)
    mean = sum(xs) / len(xs)

    def fmt(v):
        return str(int(v)) if float(v).is_integer() else f"{v:.2f}"
    return f"{fmt(mean)} [{fmt(min(xs))}, {fmt(max(xs))}]"


def rupees(xs) -> str:
    xs = [x / 100 for x in xs]
    return f"₹{sum(xs) / len(xs):.2f} [₹{min(xs):.2f}, ₹{max(xs):.2f}]"


def overdraw(lines):
    d = json.loads((R / "overdraw.json").read_text())
    runs = d["runs"]
    n, m = runs[0]["n"], runs[0]["m"]
    lines += [f"## Overdraw: {n} concurrent streams, balance covers the first {m} at their actual price",
              f"{len({r['seed'] for r in runs})} seeds; mean [min, max] across seeds. max_tokens {runs[0]['max_tokens']}.", "",
              "| | naive check-then-charge | reserve-and-settle |", "|---|---|---|"]
    by = {mode: [r for r in runs if r["mode"] == mode] for mode in ("naive", "reserve")}
    rows = [("balance (paise)", lambda rs: agg(r["balance_paise"] for r in rs)),
            ("requests served", lambda rs: agg(r["served"] for r in rs)),
            ("refused with 402", lambda rs: agg(r["refused_402"] for r in rs)),
            ("charges that took the balance below zero", lambda rs: agg(r["charges_overdrawing"] for r in rs)),
            ("overdrawn at the end", lambda rs: rupees(r["overdrawn_paise"] for r in rs)),
            ("owed but not collected (uncollected_paise)", lambda rs: agg(r["uncollected_paise"] for r in rs)),
            ("balance left unspent", lambda rs: rupees(r["unspent_paise"] for r in rs)),
            ("ledger trial balance (paise)", lambda rs: agg(r["trial_balance_paise"] for r in rs))]
    for label, f in rows:
        lines.append(f"| {label} | {f(by['naive'])} | {f(by['reserve'])} |")
    per_seed = [(r["charges_overdrawing"], r["completed_charges"]) for r in by["reserve"]]
    lines += ["", "Reserve-and-settle, charges that overdrew per seed: "
              + ", ".join(f"{o} of {t}" for o, t in per_seed) + ". "
              "Zero is guaranteed by construction, not estimated: the settle script never takes more than the available "
              "balance and records any shortfall as uncollected. The experiment and the tests check that the code does "
              "what the design says; they are not a statistical bound on a failure rate.", ""]


def faults(lines):
    d = json.loads((R / "faults.json").read_text())
    runs = d["runs"]
    by = {mode: [r for r in runs if r["mode"] == mode] for mode in ("naive", "reserve")}
    lines += [f"## Faults: {runs[0]['n_logical']} logical requests, 40 at a time, two customers",
              f"Upstream faults {d['faults']}; client behaviours {d['behaviours']}. "
              f"{len(by['naive'])} seeds; mean [min, max].", "",
              "| | naive | reserve-and-settle |", "|---|---|---|"]

    def dup_keys(r):
        return r["behaviours"]["duplicate"] + r["behaviours"]["retry_after"]

    rows = [("responses completed", lambda rs: agg(r["responses_completed"] for r in rs)),
            ("served from the idempotency store (replays)", lambda rs: agg(r["replayed"] for r in rs)),
            ("idempotency keys charged for two or more completions", lambda rs: agg(r["keys_charged_twice_or_more"] for r in rs)),
            ("  (keys that were sent twice: duplicates + retries after success)", lambda rs: agg(dup_keys(r) for r in rs)),
            ("charges that took a balance below zero", lambda rs: agg(r["charges_overdrawing"] for r in rs)),
            ("tight customer overdrawn", lambda rs: rupees(r["customers"]["tight"]["overdrawn_paise"] for r in rs)),
            ("owed but not collected, both customers (uncollected_paise)", lambda rs: agg(r["uncollected_paise"] for r in rs)),
            ("Redis vs ledger drift, both customers (paise)",
             lambda rs: agg(sum(abs(c["redis_ledger_drift_paise"]) for c in r["customers"].values()) for r in rs)),
            ("holds still open after the run",
             lambda rs: agg(sum(c["redis_held_paise"] > 0 for c in r["customers"].values()) for r in rs)),
            ("attempts settled as failed (charged 0)", lambda rs: agg(r["attempts_by_status"].get("failed", 0) for r in rs)),
            ("attempts settled as aborted by the client", lambda rs: agg(r["attempts_by_status"].get("aborted", 0) for r in rs)),
            ("requests the client gave up on after 8 tries", lambda rs: agg(r["gave_up"] for r in rs)),
            ("upstream cost recorded (paise)", lambda rs: agg(r["cost_paise"] for r in rs)),
            ("charged (paise)", lambda rs: agg(r["charged_paise"] for r in rs))]
    for label, f in rows:
        lines.append(f"| {label} | {f(by['naive'])} | {f(by['reserve'])} |")
    per_seed = [(r["keys_charged_twice_or_more"], dup_keys(r)) for r in by["reserve"]]
    lines += ["", "Reserve-and-settle, keys charged twice per seed: " + ", ".join(f"{t} of {k} sent twice" for t, k in per_seed) + ".",
              "",
              "The naive arm has no idempotency store at all, so its double-charge row measures a missing feature, not a "
              "race in a comparable design: every key the client sends twice is a separate request to it. The comparison "
              "that isolates the race is the overdraw rows.", ""]
    calls = {}
    for r in by["reserve"]:
        for k, v in r["provider_calls"].items():
            calls[k] = calls.get(k, 0) + v
    lines += [f"Mock provider calls under reserve-and-settle, all seeds: {calls}.", ""]
    gave = [u for r in by["reserve"] for u in r.get("unanswered", [])]
    if gave:
        lines += [f"Unanswered under reserve-and-settle ({len(gave)}): status sequences "
                  f"{sorted({' '.join(map(str, u['statuses'])) for u in gave})[:8]}.", ""]


def latency(lines):
    d = json.loads((R / "invalid" / "latency.json").read_text())
    s = d["summary"]
    lines += [f"## Latency (INVALID): {d['n_per_round']} requests x {d['rounds']} rounds per mode, {d['concurrency']} at a time, "
              f"max_tokens {d['max_tokens']}, local mock (80 ms to first token)",
              "**This measurement is invalid and supports no claim.** It ran on a heavily shared laptop: between-round noise "
              "is larger than any effect, both metered modes came out faster than no metering, and the bootstrap intervals "
              "resample within rounds, so they are too narrow. Kept for the record; see results/invalid/README.md. "
              "Use the overhead table above.", "",
              "Added latency is mode minus `off` over the same requests, with a 95% paired bootstrap interval.", "",
              "| mode | p50 TTFT | p95 TTFT | p50 total | p95 total | added p95 TTFT | added p95 total |",
              "|---|---|---|---|---|---|---|"]
    for mode in ("off", "naive", "reserve"):
        m = s[mode]

        def add(k, m=m):
            return "-" if k not in m else f"{m[k][0]:+.1f} ms [{m[k][1]:+.1f}, {m[k][2]:+.1f}]"
        lines.append(f"| {mode} | {m['p50_ttft_ms']:.1f} ms | {m['p95_ttft_ms']:.1f} ms | {m['p50_total_ms']:.1f} ms | "
                     f"{m['p95_total_ms']:.1f} ms | {add('added_p95_ttft_ms')} | {add('added_p95_total_ms')} |")
    per_round = {}
    for mode, rows in d["per_request"].items():
        for rnd in sorted({x["round"] for x in rows}):
            t = sorted(x["ttft_s"] for x in rows if x["round"] == rnd)
            per_round.setdefault(mode, []).append(round(1000 * t[min(len(t) - 1, int(0.95 * len(t)))], 1))
    lines += ["", "p95 time to first token by round (ms), to show the between-round noise: "
              + "; ".join(f"{mode} {per_round[mode]}" for mode in ("off", "naive", "reserve")), "",
              "Time spent metering inside the gateway, per request (ms):", "",
              "| mode | before the upstream call p50 / p95 / p99 | after the stream p50 / p95 / p99 |", "|---|---|---|"]
    for mode in ("naive", "reserve"):
        b, a = s[mode]["server_metering_before_upstream_ms"], s[mode]["server_metering_after_stream_ms"]
        lines.append(f"| {mode} | {b['p50']} / {b['p95']} / {b['p99']} | {a['p50']} / {a['p95']} / {a['p99']} |")
    lines.append("")


def overhead(lines):
    d = json.loads((R / "overhead.json").read_text())
    lines += [f"## Overhead: the metering steps alone, {d['n']} requests, no streams running", "",
              "| concurrency | estimate + hold price p50 / p95 / p99 | reserve p50 / p95 / p99 | settle p50 / p95 / p99 "
              "| ledger write (mean, by the drainer) |", "|---|---|---|---|---|"]
    for key, v in d["results"].items():
        f = lambda k, v=v: f"{v[k]['p50']} / {v[k]['p95']} / {v[k]['p99']} ms"
        lines.append(f"| {key.split('_')[1]} | {f('estimate_ms')} | {f('reserve_ms')} | {f('settle_ms')} "
                     f"| {v['ledger_write_ms_mean']} ms |")
    lines.append("")


def main():
    lines = ["# Results", "", "Generated by scripts/summarize.py from the JSON files in this directory.", ""]
    for name, f in (("overdraw", overdraw), ("faults", faults), ("overhead", overhead), ("invalid/latency", latency)):
        if (R / f"{name}.json").exists():
            f(lines)
    (R / "summary.md").write_text("\n".join(lines))
    print("\n".join(lines))


if __name__ == "__main__":
    main()
