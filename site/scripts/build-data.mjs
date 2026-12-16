// Reads the committed results/ files and writes trimmed JSON for the page into public/data/.
// Every number the page shows comes from here. A missing source file fails the build.
import { readFileSync, writeFileSync, mkdirSync, existsSync } from 'node:fs';
import { execSync } from 'node:child_process';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const repo = join(here, '..', '..');
const out = join(here, '..', 'public', 'data');
const REPO = 'wi-fi2/meterline';

function load(rel) {
  const p = join(repo, rel);
  if (!existsSync(p)) {
    console.error(`build-data: missing source file ${rel}`);
    process.exit(1);
  }
  return JSON.parse(readFileSync(p, 'utf8'));
}

function sha() {
  if (process.env.GITHUB_SHA) return process.env.GITHUB_SHA;
  return execSync('git rev-parse HEAD', { cwd: repo }).toString().trim();
}

const SHA = sha();
const blob = (rel) => `https://github.com/${REPO}/blob/${SHA}/${rel}`;

const overdraw = load('results/overdraw.json');
const faults = load('results/faults.json');
const smoke = load('results/smoke.json');
const smoke1 = load('results/smoke-run1-groq-20b-quota-exhausted.json');
const index = load('results/index_bench.json');
const overhead = load('results/overhead.json');

// ---------- formatting ----------
const rupees = (paise) => {
  const neg = paise < 0;
  const s = (Math.abs(paise) / 100).toFixed(2);
  return (neg ? '−' : '') + '₹' + s;
};
const int = (n) => Math.round(n).toLocaleString('en-IN');
const mean = (a) => a.reduce((x, y) => x + y, 0) / a.length;
const one = (n) => (Number.isInteger(n) ? String(n) : n.toFixed(1));

// values: key -> { v: display string, src: repo-relative source file }
const values = {};
const put = (key, v, src) => {
  values[key] = { v: String(v), src };
};

// ---------- overdraw ----------
const OD = 'results/overdraw.json';
const naive = overdraw.runs.filter((r) => r.mode === 'naive').sort((a, b) => a.seed - b.seed);
const reserve = overdraw.runs.filter((r) => r.mode === 'reserve').sort((a, b) => a.seed - b.seed);
if (naive.length !== 5 || reserve.length !== 5) throw new Error('expected 5 seeds per mode');

const odN = naive.map((r) => r.overdrawn_paise);
put('n', naive[0].n, OD);
put('m', naive[0].m, OD);
put('maxTokens', naive[0].max_tokens, OD);
put('seeds', naive.length, OD);
put('naiveOverdrawnMean', rupees(mean(odN)), OD);
put('naiveOverdrawnMin', rupees(Math.min(...odN)), OD);
put('naiveOverdrawnMax', rupees(Math.max(...odN)), OD);
put('reserveOverdrawnMax', rupees(Math.max(...reserve.map((r) => r.overdrawn_paise))), OD);
const below = naive.map((r) => r.charges_overdrawing);
put('naiveBelowMean', one(mean(below)), OD);
put('naiveBelowMin', Math.min(...below), OD);
put('naiveBelowMax', Math.max(...below), OD);
put('reserveBelowMax', Math.max(...reserve.map((r) => r.charges_overdrawing)), OD);
const served = reserve.map((r) => r.served);
put('reserveServedMean', Math.round(mean(served)), OD);
put('reserveServedMin', Math.min(...served), OD);
put('reserveServedMax', Math.max(...served), OD);
put('naiveServed', naive[0].served, OD);
const unspent = reserve.map((r) => r.unspent_paise);
put('reserveUnspentMean', rupees(mean(unspent)), OD);
put('reserveUnspentMin', rupees(Math.min(...unspent)), OD);
put('reserveUnspentMax', rupees(Math.max(...unspent)), OD);
const refused = reserve.map((r) => r.refused_402);
put('reserveRefusedMin', Math.min(...refused), OD);
put('reserveRefusedMax', Math.max(...refused), OD);
const bal = naive.map((r) => r.balance_paise);
put('balanceMin', rupees(Math.min(...bal)), OD);
put('balanceMax', rupees(Math.max(...bal)), OD);
put('trialMaxAbs', Math.max(...overdraw.runs.map((r) => Math.abs(r.trial_balance_paise))), OD);
put('uncollectedMax', Math.max(...overdraw.runs.map((r) => r.uncollected_paise)), OD);

// ---------- faults ----------
const FA = 'results/faults.json';
const fN = faults.runs.filter((r) => r.mode === 'naive').sort((a, b) => a.seed - b.seed);
const fR = faults.runs.filter((r) => r.mode === 'reserve').sort((a, b) => a.seed - b.seed);
const sentTwice = (r) => r.behaviours.duplicate + r.behaviours.retry_after;
const sentTwiceR = fR.map(sentTwice);
put('faultsKeysTwiceTotal', sentTwiceR.reduce((a, b) => a + b, 0), FA);
put('faultsChargedTwiceReserveTotal', fR.reduce((a, r) => a + r.keys_charged_twice_or_more, 0), FA);
put('faultsSentTwiceMin', Math.min(...sentTwiceR), FA);
put('faultsSentTwiceMax', Math.max(...sentTwiceR), FA);
put('faultsSentTwiceMean', one(mean(sentTwiceR)), FA);
const ctN = fN.map((r) => r.keys_charged_twice_or_more);
put('faultsChargedTwiceNaiveMean', one(mean(ctN)), FA);
put('faultsChargedTwiceNaiveMin', Math.min(...ctN), FA);
put('faultsChargedTwiceNaiveMax', Math.max(...ctN), FA);
const tightN = fN.map((r) => r.customers.tight.overdrawn_paise);
put('faultsTightNaiveMean', rupees(mean(tightN)), FA);
put('faultsTightNaiveMin', rupees(Math.min(...tightN)), FA);
put('faultsTightNaiveMax', rupees(Math.max(...tightN)), FA);
put('faultsTightReserveMax', rupees(Math.max(...fR.map((r) => r.customers.tight.overdrawn_paise))), FA);
const drift = faults.runs.flatMap((r) => Object.values(r.customers).map((c) => Math.abs(c.redis_ledger_drift_paise)));
put('faultsDriftMax', Math.max(...drift), FA);
const driftOf = (runs) => Math.max(...runs.flatMap((r) => Object.values(r.customers).map((c) => Math.abs(c.redis_ledger_drift_paise))));
put('faultsDriftNaive', driftOf(fN), FA);
put('faultsDriftReserve', driftOf(fR), FA);
put('faultsLogical', fR[0].n_logical, FA);
const gaveUp = fR.reduce((a, r) => a + r.unanswered.length, 0);
const logicalTotal = fR.reduce((a, r) => a + r.n_logical, 0);
put('faultsGaveUp', gaveUp, FA);
put('faultsLogicalTotal', int(logicalTotal), FA);

// ---------- smoke (live providers) ----------
const SM = 'results/smoke.json';
const groq = smoke.primary.summary.per_deployment['groq-gpt-oss-120b'];
const gem2 = smoke.primary.summary.per_deployment['gemini-flash-lite'];
const deltas = groq.prompt_reported_minus_estimate_tokens;
const constant = deltas.every((d) => d === deltas[0]);
if (!constant) throw new Error('groq overhead is no longer constant; rewrite the copy');
put('groqOverhead', deltas[0], SM);
put('groqRequests', groq.requests, SM);
put('groqCoversWithout', groq.bound_covers_reported_prompt_without_overhead.replace('/', ' of '), SM);
put('groqCoversWith', groq.bound_with_overhead_covers_second_half.replace('/', ' of '), SM);
put('groqCalibrated', groq.calibrated_overhead_from_first_half, SM);
put('groqBilled', int(groq.billed_completion_tokens), SM);
put('groqVisible', int(groq.visible_completion_tokens), SM);
put('groqHiddenPct', Math.round((1 - groq.visible_completion_tokens / groq.billed_completion_tokens) * 100) + '%', SM);
const SM1 = 'results/smoke-run1-groq-20b-quota-exhausted.json';
const gem1 = smoke1.primary.summary.per_deployment['gemini-flash-lite'];
put('geminiAboveMax', `${gem1.completion_above_max_tokens} of ${gem1.requests}`, SM1);
put('smokeMaxTokens', smoke.max_tokens, SM);
const liveDeltas = {
  groq: deltas,
  gemini: gem2.prompt_reported_minus_estimate_tokens,
  geminiRun1: gem1.prompt_reported_minus_estimate_tokens,
};

// ---------- index bench ----------
const IX = 'results/index_bench.json';
const ms = (x) => (x >= 10 ? int(x) : x.toFixed(2)) + ' ms';
put('ixBalanceWith', ms(index.wallet_balance.with_index.median_ms), IX);
put('ixBalanceWithout', ms(index.wallet_balance.without_index.median_ms), IX);
put('ixBalanceX', Math.round(index.wallet_balance.without_index.median_ms / index.wallet_balance.with_index.median_ms) + '×', IX);
put('ixInvoiceWith', ms(index.invoice_window.with_index.median_ms), IX);
put('ixInvoiceWithout', ms(index.invoice_window.without_index.median_ms), IX);
put('ixInvoiceX', Math.round(index.invoice_window.without_index.median_ms / index.invoice_window.with_index.median_ms) + '×', IX);
put('ixPostings', (index.postings / 1e6).toFixed(0) + 'M', IX);
put('ixCustomers', int(index.customers), IX);
put('ixPerCustomer', index.requests_per_customer, IX);
put('ixRuns', index.runs_per_query, IX);

// ---------- overhead ----------
const OH = 'results/overhead.json';
const c1 = overhead.results.concurrency_1;
put('ohEstimate', c1.estimate_ms.p50 + ' ms', OH);
put('ohReserve', c1.reserve_ms.p50 + ' ms', OH);
put('ohSettle', c1.settle_ms.p50 + ' ms', OH);
put('ohN', int(overhead.n), OH);

// ---------- re-enacted race, per seed ----------
// overdraw.json records per-run totals only, not the order of events. The replay re-enacts an
// order (shorter replies finish first, so charges grow over time) and per-request amounts, while
// keeping every total exact: requests, served, refused, charged, charges below zero, final balance.
function ramp(total, k, lo = 0.6, hi = 1.4) {
  // k integer amounts summing to total, rising roughly linearly from lo to hi times the mean
  if (k === 0) return [];
  const w = Array.from({ length: k }, (_, i) => lo + ((hi - lo) * i) / Math.max(1, k - 1));
  const ws = w.reduce((a, b) => a + b, 0);
  const raw = w.map((x) => (x / ws) * total);
  const a = raw.map(Math.floor);
  let rem = total - a.reduce((x, y) => x + y, 0);
  const order = raw.map((x, i) => [x - Math.floor(x), i]).sort((p, q) => q[0] - p[0]);
  for (let j = 0; rem > 0; j++, rem--) a[order[j % k][1]] += 1;
  return a;
}

function naiveCharges(r) {
  // r.served charges summing to r.charged_paise; exactly r.charges_overdrawing of them leave the
  // balance below zero, so the first (served - below) must fit in the balance.
  const k = r.served;
  const below = r.charges_overdrawing;
  const kAbove = k - below;
  // the in-balance prefix: as large as the balance allows, still rising
  const first = ramp(r.balance_paise - kAbove >= 0 ? r.balance_paise - (kAbove > 0 ? 1 : 0) : 0, kAbove, 0.6, 1.0);
  const rest = ramp(r.charged_paise - first.reduce((a, b) => a + b, 0), below, 1.0, 1.4);
  const all = first.concat(rest);
  let b = r.balance_paise;
  let cnt = 0;
  for (const c of all) {
    b -= c;
    if (b < 0) cnt++;
  }
  if (cnt !== below || b !== r.balance_paise - r.charged_paise || all.length !== k) {
    throw new Error(`naive re-enactment does not match seed ${r.seed}: ${cnt} vs ${below}`);
  }
  return all;
}

function reserveHolds(r) {
  // r.served holds admitted, then the next request's hold does not fit. Uniform integer hold h with
  // served*h <= balance < (served+1)*h when one exists.
  const s = r.served;
  for (let h = Math.ceil(r.balance_paise / (s + 1)); h <= Math.floor(r.balance_paise / s); h++) {
    if (s * h <= r.balance_paise && (s + 1) * h > r.balance_paise) return h;
  }
  throw new Error(`no uniform hold for seed ${r.seed}`);
}

const replay = naive.map((n) => {
  const rv = reserve.find((x) => x.seed === n.seed);
  const f = { naive: fN.find((x) => x.seed === n.seed), reserve: fR.find((x) => x.seed === n.seed) };
  const hold = reserveHolds(rv);
  // a settle never exceeds its hold: narrow the ramp until it fits
  let settles = [];
  for (const spread of [0.4, 0.3, 0.2, 0.1, 0]) {
    settles = ramp(rv.charged_paise, rv.served, 1 - spread, 1 + spread);
    if (settles.every((c) => c <= hold)) break;
  }
  if (settles.some((c) => c > hold)) throw new Error(`settle above hold for seed ${n.seed}`);
  return {
    seed: n.seed,
    n: n.n,
    balance: n.balance_paise,
    naive: {
      served: n.served,
      refused: n.refused_402,
      charged: n.charged_paise,
      below: n.charges_overdrawing,
      final: n.ledger_balance_paise,
      charges: naiveCharges(n),
    },
    reserve: {
      served: rv.served,
      refused: rv.refused_402,
      charged: rv.charged_paise,
      below: rv.charges_overdrawing,
      final: rv.ledger_balance_paise,
      unspent: rv.unspent_paise,
      hold,
      settles,
    },
    faults: {
      sentTwice: sentTwice(f.reserve),
      naiveChargedTwice: f.naive.keys_charged_twice_or_more,
      reserveChargedTwice: f.reserve.keys_charged_twice_or_more,
      naiveTight: f.naive.customers.tight.overdrawn_paise,
      reserveTight: f.reserve.customers.tight.overdrawn_paise,
    },
  };
});

// ---------- per-seed table rows (for the hero chart's data table) ----------
const seedsTable = replay.map((r) => ({
  seed: r.seed,
  balance: rupees(r.balance),
  naiveFinal: rupees(r.naive.final),
  naiveBelow: r.naive.below,
  reserveFinal: rupees(r.reserve.final),
  reserveServed: r.reserve.served,
}));

mkdirSync(out, { recursive: true });
const meta = { repo: REPO, sha: SHA, short: SHA.slice(0, 7), blob: `https://github.com/${REPO}/blob/${SHA}/` };
for (const k of Object.keys(values)) values[k].href = blob(values[k].src);
writeFileSync(join(out, 'site.json'), JSON.stringify({ meta, values, seedsTable, liveDeltas, index: {
  balance: { with: index.wallet_balance.with_index.median_ms, without: index.wallet_balance.without_index.median_ms },
  invoice: { with: index.invoice_window.with_index.median_ms, without: index.invoice_window.without_index.median_ms },
} }));
writeFileSync(join(out, 'replay.json'), JSON.stringify({ meta, sources: [OD, FA].map((s) => ({ path: s, href: blob(s) })), seeds: replay }));
console.log(`build-data: ${Object.keys(values).length} values, ${replay.length} seeds, sha ${SHA.slice(0, 7)}`);
