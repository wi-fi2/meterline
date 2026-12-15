# meterline

**An OpenAI-compatible LLM gateway with a prepaid wallet that never overdraws.** meterline sits in
front of model providers. It charges each customer's prepaid balance for the tokens their requests
actually use, and it refuses a request before it starts when the balance cannot cover it.

Counting tokens is the easy part. The hard part is concurrency. Two hundred streaming requests
from one customer can arrive at once, each takes seconds, and the price of each is only known when
its stream ends. meterline is built around three ideas:

1. **Reserve, then settle.** Before calling the model, the gateway holds the request's worst-case
   price (a bound on the prompt plus `max_tokens` of output) in one atomic Redis Lua script. When
   the stream ends, it settles at the usage the provider reports and returns the rest of the hold.
   No interleaving of concurrent requests can promise the same paisa twice.
2. **Redis is the hot path, Postgres is the record.** Each settle appends a usage record to an
   outbox in the same Lua script, so a charge cannot exist in Redis without its record. A drainer
   writes the records into an append-only, double-entry ledger in integer paise, idempotent on the
   attempt id. `meterline reconcile` checks that Redis and the ledger agree.
3. **Measured against the obvious design.** A check-then-charge gateway (read the balance, call
   the model, subtract afterwards) runs the same load, and the difference is counted in paise.

```mermaid
flowchart LR
    C([Client / SDK]) -->|POST /v1/chat/completions<br/>X-Customer-Id, Idempotency-Key| G[Gateway<br/>FastAPI]
    G -->|1. reserve worst case<br/>Lua| R[(Redis<br/>balances, holds,<br/>idempotency, outbox)]
    G -->|2. stream via LiteLLM<br/>fallback + circuit breaker| P1[Provider A]
    G -.->|429 / 5xx before first token| P2[Provider B]
    G -->|3. settle at reported usage<br/>Lua, appends outbox record| R
    R -->|drain, idempotent| L[(Postgres<br/>double-entry ledger<br/>usage rows)]
    L --> A[Margin report, invoice JSON,<br/>read-only MCP tool]
```

## Results

Measured against a local mock provider that streams real OpenAssistant replies, five seeds per
experiment, mean [min, max] across seeds. The overdraw, faults and latency runs were produced at
commit `fca8294`, the overhead run at `9eaf401`. Every number below is in [`results/summary.md`](results/summary.md),
generated from the raw JSON in [`results/`](results).

| Question | Naive check-then-charge | Reserve-and-settle |
|---|---|---|
| 200 concurrent streams, balance covers 50: overdrawn? | yes, every seed: ₹27.35 [₹27.17, ₹27.56] overdrawn, 137.8 [121, 146] charges taken below zero | **no**: 0 of 175 charges overdrew (95% upper bound 2.1%) |
| ... how many of the 50 it could pay for were served? | all 200 | 35 [33, 36]; ₹2.84 [₹2.21, ₹3.70] left unspent |
| Faults and retries: keys charged for two completions | 39.4 [32, 45] of 56.6 keys sent twice | **0** of 283 keys sent twice (95% upper bound 1.3%) |
| Faults: customer with a tight balance overdrawn | ₹2.25 [₹1.38, ₹3.23] | ₹0.00 in all seeds |
| Redis vs Postgres ledger after every run | 0 paise drift | 0 paise drift; trial balance 0 |
| Metering cost per request, measured alone (one at a time) | | p50 0.25 ms estimate + 0.68 ms reserve before the call; 0.72 ms settle after |
| Added p95 latency end to end vs no metering | not resolved: see [Latency](#latency) | not resolved |
| Live providers (Groq, Gemini): charge = sell price of reported usage | | yes, 65 of 65 requests with usage (53 served live, 12 replayed from the run's cache); ledger drift 0 |

Two findings from the live runs changed the design:

- **Groq's gpt-oss-120b bills exactly 64 more prompt tokens than a local tokenizer counts**, on
  all 26 requests: the model's chat-format preamble. Without a correction, the hold's prompt bound
  covered the billed prompt on 0 of 26 requests. meterline now has a per-deployment
  `prompt_overhead`; calibrated on the first 13 requests, it covers the other 13.
- **Visible text is not the bill.** The same model billed 11,422 completion tokens while streaming
  7,524 tokens of visible text (34% of the billed tokens were never streamed: reasoning).
  Gemini 3.5 Flash-Lite reported more completion tokens than `max_tokens` on 2 of 26 requests
  (531 both times, for 512). A gateway that meters from the text it relays, or trusts `max_tokens` as
  a ceiling, undercharges.

The reserve-and-settle cost is the second row: holding the worst case turned away 15 of the 50
requests the balance could have paid for. That is the price of the guarantee, and it is measured,
not hidden.

## Try it in a minute

No API key needed: the gateway runs against a local mock provider. You need Python 3.10+ and
Postgres and Redis on your PATH (`brew install postgresql redis`); the load test starts throwaway
instances of both itself.

```bash
pip install -e .
meterline loadtest overdraw --quick     # 40 concurrent streams against a balance for 10, both designs
# {"seed": 0, "mode": "naive",   "served": 40,  "refused_402": 0,   "charges_overdrawing": ..., "overdrawn_paise": ..., ...}
# {"seed": 0, "mode": "reserve", "served": ..., "refused_402": ..., "charges_overdrawing": 0,   "overdrawn_paise": 0, ...}
# wrote results/tmp/overdraw.json
```

`--quick` writes to `results/tmp/` (gitignored), so it never overwrites the committed results; pass
`--out` to choose another directory.

Or run the pieces by hand, with Postgres and Redis already running:

```bash
export DATABASE_URL=postgresql://localhost/meterline REDIS_URL=redis://localhost:6379/0
meterline mock --port 9100 &                       # seeded mock provider (examples/mock.toml points here)
meterline serve --config examples/mock.toml &      # the gateway on :8080
meterline topup acme 1000 --id first-topup         # ₹10.00: written to the ledger, then to Redis

curl -N localhost:8080/v1/chat/completions -H 'X-Customer-Id: acme' -H 'Idempotency-Key: k1' \
  -H 'content-type: application/json' \
  -d '{"model":"mock-large","stream":true,"max_tokens":60,"messages":[{"role":"user","content":"Why is the sky blue?"}]}'
# ... data: {"choices": [], "usage": {...}, "meterline": {"charged_paise": ..., "balance_paise": ...}}

meterline reconcile              # Redis vs ledger per customer; exits 1 on any drift
meterline report                 # revenue, upstream cost and margin per customer
meterline report --invoice acme  # invoice JSON by model, agent and tool, with opening and closing balance
```

Any OpenAI client works against it. Send `X-Customer-Id`, and optionally `X-Agent-Id` and
`X-Tool` (for attribution) and `Idempotency-Key`. A TypeScript client with no runtime
dependencies is in [`sdk/ts`](sdk/ts):

```ts
import { Meterline } from "./sdk/ts/src/index.ts";

const ml = new Meterline({ baseUrl: "http://localhost:8080", customerId: "acme", agentId: "planner" });
for await (const ev of ml.stream({ model: "mock-large", messages: [{ role: "user", content: "hi" }], idempotencyKey: "k2" })) {
  if (ev.type === "delta") process.stdout.write(ev.text);
  else console.log("\ncharged", ev.charge.charged_paise, "paise");
}
```

`meterline mcp` serves the same reports as two read-only MCP tools (`customer_usage` and
`margin_report`) over stdio, on a database session that cannot write.

## How a request is charged

| Outcome | What the customer pays | The Idempotency-Key afterwards |
|---|---|---|
| Stream completes | provider-reported usage at the model's sell price | stores the response; a retry gets it back, uncharged |
| Client disconnects mid-stream | the prompt plus the tokens already delivered (counted locally) | freed, so a retry runs |
| Upstream fails mid-stream, or the request passes its deadline | nothing (the upstream cost is still recorded against us) | freed |
| No deployment answers (all 429/5xx, or circuits open) | nothing; the hold is released | freed |
| Same key while the first is still running | nothing; HTTP 409 | unchanged |
| Same key with a different request body | nothing; HTTP 422 | unchanged |
| Balance below the worst-case price | nothing; HTTP 402 with available and required paise | unchanged |
| `max_tokens` not a positive integer, malformed body | nothing; HTTP 400, before anything is held | unchanged |

The idempotency record stores a SHA-256 of the request body (without `stream`, since a stored
response replays as either form), so a key reused for a different request is refused instead of
replaying the wrong answer. The Lua scripts also refuse a negative hold, a negative price and a
non-positive top-up, so a bad caller cannot turn a charge into a credit. A top-up retried with an
id the ledger already holds must carry the amount the ledger recorded for it, or it gets HTTP 409.

Prices are integer paise per million tokens, and a request's amount is rounded up to the next
paisa once. If the provider reports more tokens than the hold assumed, the settle takes the excess
from the available balance only as far as it reaches and records the rest as `uncollected_paise`.
The balance never goes below zero.

Settling runs in a cancel-shielded block. The streaming response closes its own body generator,
because Starlette stops iterating a body when the client leaves but does not close it. A gateway
that dies mid-request leaves its hold behind: a sweeper releases holds older than `hold_ttl_s`
(600 s), and the config refuses a request deadline at or above that.

Fallback happens only before the first token. Once text has reached the client, a second provider
cannot continue it, so a mid-stream failure ends the request (charged nothing). Each deployment has
a circuit breaker: three consecutive retryable failures open it for 10 s, then one trial request is
let through.

## The ledger

Accounts of four kinds (asset, liability, revenue, expense), signed postings (debit positive), every journal entry summing to zero:

| Event | Postings |
|---|---|
| top-up of X | `cash` +X, `wallet:<customer>` −X |
| request charged C, upstream cost K | `wallet:<customer>` +C, `revenue` −C, `cogs` +K, `payable:<deployment>` −K |

A deferred constraint trigger rejects any entry that does not balance at commit, and triggers refuse
`UPDATE`, `DELETE` and `TRUNCATE` on `journal`, `postings` and `usage`. Every entry has a unique
idempotency key (`topup:["<customer>","<id>"]`, JSON so that no customer and id pair can be
read as another, and `usage:<attempt>`), so the at-least-once outbox can
deliver a record twice without effect. The load tests found one bug here: top-up keys were at
first not scoped by customer, so a second customer reusing a top-up id was silently skipped in
Postgres but credited in Redis. Reconciliation caught it as 324 paise of drift.

Three indexes, and what they buy, measured on a synthetic ledger of 2,000 customers x 500 requests
(2M postings, 1M usage rows, Postgres 14, 30 runs per query; [`scripts/index_bench.py`](scripts/index_bench.py)):

| Query | Index | With | Without |
|---|---|---|---|
| a customer's balance: sum of their wallet postings | `postings (account_id) INCLUDE (amount)`: an index-only scan of one customer's rows | 0.46 ms median | 133 ms (parallel scan of every posting) |
| a customer's usage over 30 days, for an invoice | `usage (customer_id, created_at)` | 1.99 ms | 118 ms (scan of every usage row) |
| a usage row's money, for reports | `postings (journal_id)` | joined per row in reports; not benchmarked separately | |

The balance index includes `amount` so the sum never touches the table heap. The hot path reads
balances from Redis, so these indexes serve reconciliation, invoices and reports.

## Attribution

Requests carry `customer_id`, `agent_id` and `tool`. The margin report and the invoice read money
from the ledger, not from the usage rows: each usage row joins to its journal entry's postings, so
the report adds up the same paise the books balance on.

```sql
WITH money AS (
  SELECT u.attempt_id,
         coalesce(sum(-p.amount) FILTER (WHERE a.name = 'revenue'), 0) AS revenue,
         coalesce(sum(p.amount)  FILTER (WHERE a.name = 'cogs'), 0)    AS cost
  FROM usage u
  LEFT JOIN postings p ON p.journal_id = u.journal_id
  LEFT JOIN accounts a ON a.id = p.account_id
  GROUP BY u.attempt_id)
SELECT u.customer_id, count(*), sum(m.revenue), sum(m.cost), sum(m.revenue) - sum(m.cost) AS margin
FROM usage u JOIN money m USING (attempt_id) GROUP BY u.customer_id;
```

Each deployment has its own cost, so margin depends on who served the request. In the live
configuration the sell price is the more expensive deployment's cost plus 25%; a request that
falls back from Groq to Gemini earns much less than one Groq serves, and the report shows it.

## Method

**Mock provider.** [`mock_upstream.py`](src/meterline/mock_upstream.py) serves OpenAI-style streams.
Replies are the top-ranked assistant reply to the prompt from the OpenAssistant
[oasst1](https://huggingface.co/datasets/OpenAssistant/oasst1) validation split (Apache-2.0):
186 English conversation openers and their replies, in [`data/oasst1_pairs.jsonl`](data/oasst1_pairs.jsonl)
(built by [`scripts/fetch_oasst1.py`](scripts/fetch_oasst1.py); the Apache-2.0 licence and a notice of what was
extracted are next to it in [`data/`](data)). Replies stream three tokens per chunk,
12 ms apart, after 80 ms; they are cut at `max_tokens`. Usage is counted with the same tokenizer
the gateway estimates with, so prompt estimates are exact against the mock. The live runs are where
they are not. Faults are drawn per call from a generator seeded by the seed, the request and how
many times it was seen.

**Prices.** The mock model sells at ₹250 / ₹1,000 per million prompt / completion tokens and costs
₹200 / ₹800 (inputs chosen for the experiment, roughly a GPT-4o-class price). The live
configuration ([`examples/live.toml`](examples/live.toml)) converts list prices reported by public
trackers on 16 Dec 2026 at an assumed ₹88 per US dollar. Those are inputs, not quotes.

**Overdraw.** 200 streaming requests with `max_tokens` 256, all sent at once, from one customer.
The balance is the sum of the actual prices of the first 50 requests (computable in advance
because the mock is deterministic). Five seeds; each seed samples its prompts from oasst1 with
replacement. Each design runs with its own gateway process, mock process, Postgres database and
Redis key prefix. Overdraws are counted from the usage records (the balance after each charge) and
from the final ledger balance.

**Faults.** 400 requests, 40 at a time, split between a customer with ten times the money it needs
and one with half. The mock returns 429 on 5% of calls, 500 on 5%, drops the connection mid-stream
on 3% and slows 5% eightfold. The model has two deployments, so 429s and 500s fall back. Clients:
10% send the same request twice at once with one `Idempotency-Key`, 5% resend it after it
completed, 5% disconnect after one to four chunks and retry. Clients retry 409, 429 and 5xx up to
eight times, 0.25 s apart for a 409. A key "charged twice" has two or more completed attempts with
money taken. Unanswered requests are listed in the JSON: under reserve-and-settle, 22 duplicates
across five seeds got eight 409s in a row because their twin was a slow stream still running, and
the client stopped polling after two seconds.

**Overhead.** The metering steps alone, in one process with no streams running: token estimate and
hold price, the reserve script, the settle script, and the ledger write the drainer does later.
2,000 requests, one at a time and 20 at a time.

<a id="latency"></a>**Latency.** 300 requests x 5 rounds per mode (`off`, `naive`, `reserve`), 20 at
a time, `max_tokens` 128, modes rotated across rounds. This measurement did not work on the
machine available: an M1 laptop shared with several other heavy builds (load average 6 when the
run started, 148 to 171 when checked later). The `off` baseline's p95 time to first token ranged from 610 ms to 3,767 ms
between rounds, against a mock that answers in 80 ms, and both metered modes came out *faster* than
`off`. The paired bootstrap intervals in `results/summary.md` resample requests within rounds and
are too narrow for noise that moves whole rounds. The time measured inside the gateway is also
inflated by the same contention (p50 53 ms before the upstream call under reserve). The isolated
overhead measurement is the number to use:

| metering step, one request at a time | p50 | p95 | p99 |
|---|---|---|---|
| estimate prompt tokens and price the hold | 0.25 ms | 0.37 ms | 0.82 ms |
| reserve (one Redis round trip) | 0.68 ms | 3.73 ms | 16.3 ms |
| settle (one Redis round trip) | 0.72 ms | 3.74 ms | 12.8 ms |
| ledger write (off the request path, by the drainer) | 6.6 ms mean | | |

With 20 requests contending in one process, reserve and settle rose to 9.6 / 22.3 ms and
8.4 / 23.6 ms (p50 / p95), mostly time waiting for the event loop. An end-to-end p95 comparison
needs a quiet machine; it has not been done.

## Live providers

[`meterline smoke`](src/meterline/smoke.py) runs the real gateway against Groq and Gemini free
tiers through LiteLLM. It sends 30 oasst1 prompts one at a time, then forces a fallback by putting
an always-429 mock in front of the live fallback. Every complete provider response is cached on
disk by a hash of the deployment and request, and a cached response is replayed instead of calling
the provider again, also within a run ([`data/live_cache`](data/live_cache)), and CI replays the run with no keys
([`tests/test_smoke_replay.py`](tests/test_smoke_replay.py)): every request that had usage live must
get the same usage and the same charge.

Two runs, both on 16 Dec 2026, `max_tokens` 512:

| | Run 1 ([json](results/smoke-run1-groq-20b-quota-exhausted.json)) | Run 2 ([json](results/smoke.json)) |
|---|---|---|
| deployments | `groq/openai/gpt-oss-20b`, then `gemini/gemini-3.5-flash-lite` | `groq/openai/gpt-oss-120b`, then the same Gemini |
| what happened | Groq's 100-requests-a-day free quota for the 20B model was already used; all 30 requests fell back to Gemini and the breaker opened | 26 served by Groq; the last 4 hit Groq's daily limit and fell back; 3 of those were served from run 1's recorded Gemini responses, 1 got a Gemini 429 |
| mid-stream failures | 4 Gemini 503s after text had streamed, charged 0 | none |
| prompt tokens, reported minus estimated | Gemini: −8 to +1 | Groq: +64 on all 26; Gemini: −6 to −5 |
| hold covered the reported prompt without an overhead | Gemini 26 of 26 | Groq 0 of 26; with the overhead from the first 13, 13 of 13 |
| completion tokens billed vs visible | Gemini 10,056 vs 9,609 | Groq 11,422 vs 7,524 |
| reported completion above `max_tokens` | Gemini 2 of 26 | 0 |
| charged = sell price of reported usage | 26 of 26 | 29 of 29 |
| forced-fallback scenario | 5 of 5 served by Gemini (4 from responses recorded earlier in the run, 1 live); the circuit in front opened | identical, all 5 replayed from run 1's recordings |
| Redis vs ledger drift, trial balance | 0, 0 | 0, 0 |

The 64-token overhead is now in `examples/live.toml`. The estimate uses o200k_base with LiteLLM's
message overheads; that it is off for Gemini by a few tokens in the safe direction, and off for
gpt-oss by a constant, is a fact about these two providers on this day and not a general rule.

## Limits

- **Worst-case holds turn customers away early.** A hold assumes the full `max_tokens` of output,
  so a balance that pays for M typical requests admits fewer than M at once: 35 of 50 here. Clients
  that set `max_tokens` close to what they need get more through. A smarter hold (a per-customer
  quantile of past output lengths, topped up mid-stream) would trade some of the guarantee for
  admission; it is not built.
- **One Redis.** Holds, balances and the outbox live in one Redis. Keys are hash-tagged per
  customer, but the deadline set and the outbox are global, so Redis Cluster is not supported. If
  Redis loses acknowledged writes (a failover without `appendfsync always`), recent charges and
  holds are lost; `meterline reconcile` reports the drift against Postgres but does not repair it.
- **Top-ups are two writes.** Postgres first, then Redis, each idempotent on the top-up id. A crash
  between them is repaired by re-running the same top-up, not automatically.
- **Partial streams are counted locally.** When a client leaves mid-stream there is no provider
  usage, so the delivered text is counted with o200k_base. For a reasoning model this undercounts
  what the provider bills, as the live run shows.
- **The prompt bound is only as good as its calibration.** A provider that changes its chat
  template breaks it silently until the next smoke run. The cost is `uncollected_paise`, never an
  overdraft.
- **A 409 leaves the client polling.** The duplicate of an in-flight request gets 409 with no hint
  of when to come back; 22 of 2,000 faulted requests gave up.
- **No auth.** The customer is whatever `X-Customer-Id` says. Admin top-ups need a bearer token only
  if `METERLINE_ADMIN_TOKEN` is set. Put real API-key auth in front before exposing it.
- **Latency is unmeasured end to end**, for the reason above.
- **Cut on purpose:** payment gateways, GST invoices, a dashboard, more model adapters, Kubernetes.

## Related work

[LiteLLM's proxy](https://docs.litellm.ai/docs/proxy/users) has per-key and per-user budgets. As we
read its documentation, a budget is checked before a call against the spend recorded so far, which
is the check-then-charge pattern measured here. meterline uses LiteLLM only as a library, to call
providers. [OpenMeter](https://github.com/openmeterio/openmeter), [Lago](https://github.com/getlago/lago)
and [Orb](https://www.withorb.com/) meter usage events and invoice them. They sit after the request
and do not decide whether it may start. [Stripe's idempotency keys](https://docs.stripe.com/api/idempotent_requests)
are the model for the replay behaviour. meterline is the narrow piece in between: an admission
decision on money that is atomic under concurrent streams, with a ledger to prove it, in about
1,300 lines of Python for the gateway, wallet, ledger and reports (2,400 with the mock, load tests
and CLI).

## Development

```bash
pip install -e ".[dev]"
pytest -q && ruff check .                  # starts throwaway Postgres and Redis unless DATABASE_URL / REDIS_URL are set
meterline loadtest all --out results       # the experiments above (about 25 minutes on an M1)
python scripts/summarize.py                # results/summary.md
python scripts/index_bench.py              # results/index_bench.json
cd sdk/ts && npm ci && npm test && npm run typecheck
```

Live smoke test, with keys in the environment (`GROQ_API_KEY`, `GEMINI_API_KEY`), never in a file
here: `meterline smoke --n 30`. Without keys, `meterline smoke --replay` reruns it from the cache and writes
`results/tmp/smoke-replay.json`, leaving the recorded `results/smoke.json` alone.

MIT licence.
