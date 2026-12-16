// Race replay: two ledgers take the same requests. Re-enacted order, exact per-seed totals.

interface Seed {
  seed: number;
  n: number;
  balance: number;
  naive: { served: number; refused: number; charged: number; below: number; final: number; charges: number[] };
  reserve: { served: number; refused: number; charged: number; below: number; final: number; unspent: number; hold: number; settles: number[] };
  faults: { sentTwice: number; naiveChargedTwice: number; reserveChargedTwice: number; naiveTight: number; reserveTight: number };
}
interface Data { meta: { blob: string; short: string }; seeds: Seed[] }

type Status = 'SERVED' | 'REFUSED 402' | 'OVERDRAWN' | '';
interface Row { text: string; status: Status }
interface State {
  bal: number; // ledger balance (naive) or available balance (reserve)
  held: number;
  served: number;
  refused: number;
  below: number;
  row: Row | null;
}

const rupees = (p: number) => (p < 0 ? '−' : '') + '₹' + (Math.abs(p) / 100).toFixed(2);
const pad = (i: number) => '#' + String(i).padStart(3, '0');

// small seeded permutation, so the order of completions differs per seed but is repeatable
function permutation(k: number, seed: number): number[] {
  const a = Array.from({ length: k }, (_, i) => i);
  let s = (seed + 1) * 2654435761 >>> 0;
  for (let i = k - 1; i > 0; i--) {
    s = (s * 1664525 + 1013904223) >>> 0;
    const j = s % (i + 1);
    [a[i], a[j]] = [a[j], a[i]];
  }
  return a;
}

// Build per-step states for both arms. Steps 1..n: admission. Steps n+1..2n: completions.
function timeline(d: Seed) {
  const n = d.n;
  const naive: State[] = [];
  const reserve: State[] = [];
  let a: State = { bal: d.balance, held: 0, served: 0, refused: 0, below: 0, row: null };
  let b: State = { bal: d.balance, held: 0, served: 0, refused: 0, below: 0, row: null };
  naive.push({ ...a });
  reserve.push({ ...b });
  const admitted: number[] = [];
  for (let i = 1; i <= n; i++) {
    a = { ...a, row: { text: `${pad(i)} reads ${rupees(d.balance)}: check passes`, status: '' } };
    if (b.bal >= d.reserve.hold) {
      b = { ...b, bal: b.bal - d.reserve.hold, held: b.held + d.reserve.hold, row: { text: `${pad(i)} holds ${rupees(d.reserve.hold)}`, status: '' } };
      admitted.push(i);
    } else {
      b = { ...b, refused: b.refused + 1, row: { text: `${pad(i)} needs ${rupees(d.reserve.hold)}, has ${rupees(b.bal)}`, status: 'REFUSED 402' } };
    }
    naive.push(a);
    reserve.push(b);
  }
  const order = permutation(n, d.seed).map((x) => x + 1);
  const settleOrder = permutation(admitted.length, d.seed + 7).map((x) => admitted[x]);
  // reserve settles spread evenly over the completion phase
  const settleAt = new Map<number, number>();
  d.reserve.settles.forEach((_, j) => settleAt.set(Math.round(((j + 1) * n) / d.reserve.settles.length), j));
  for (let s = 1; s <= n; s++) {
    const c = d.naive.charges[s - 1];
    const nb = a.bal - c;
    const over = nb < 0;
    a = { ...a, bal: nb, served: a.served + 1, below: a.below + (over ? 1 : 0), row: { text: `${pad(order[s - 1])} charged ${rupees(c)} → ${rupees(nb)}`, status: over ? 'OVERDRAWN' : 'SERVED' } };
    naive.push(a);
    const j = settleAt.get(s);
    if (j !== undefined) {
      const charge = d.reserve.settles[j];
      const back = d.reserve.hold - charge;
      b = { ...b, bal: b.bal + back, held: b.held - d.reserve.hold, served: b.served + 1, row: { text: `${pad(settleOrder[j])} settles ${rupees(charge)}, ${rupees(back)} back`, status: 'SERVED' } };
    } else {
      b = { ...b, row: null };
    }
    reserve.push(b);
  }
  // the totals must match the committed results exactly
  const fa = naive[naive.length - 1], fb = reserve[reserve.length - 1];
  if (fa.bal !== d.naive.final || fa.below !== d.naive.below || fa.served !== d.naive.served
    || fb.bal !== d.reserve.final || fb.served !== d.reserve.served || fb.refused !== d.reserve.refused || fb.held !== 0) {
    throw new Error('replay totals do not match results');
  }
  return { naive, reserve };
}

function el<K extends keyof HTMLElementTagNameMap>(tag: K, cls?: string, html?: string): HTMLElementTagNameMap[K] {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  if (html !== undefined) e.innerHTML = html;
  return e;
}

const tagFor = (s: Status) => s === 'SERVED' ? 'tag-served' : s === 'REFUSED 402' ? 'tag-refused' : 'tag-over';

export async function mount(host: HTMLElement) {
  const res = await fetch(new URL(host.dataset.src || 'data/replay.json', document.baseURI));
  if (!res.ok) throw new Error('replay data');
  const data: Data = await res.json();
  const reduce = window.matchMedia('(prefers-reduced-motion: reduce)').matches;

  host.innerHTML = '';
  const controls = el('div', 'rp-controls');
  const seedLabel = el('label', '', 'Seed ');
  const seedSel = el('select');
  seedSel.setAttribute('aria-label', 'Seed');
  data.seeds.forEach((s) => seedSel.append(new Option(String(s.seed), String(s.seed))));
  seedLabel.append(seedSel);
  const play = el('button', '', 'Play');
  play.type = 'button';
  play.setAttribute('aria-pressed', 'false');
  const back = el('button', '', '<span aria-hidden="true">←</span><span class="sr-only">Step back</span>');
  back.type = 'button';
  const fwd = el('button', '', '<span aria-hidden="true">→</span><span class="sr-only">Step forward</span>');
  fwd.type = 'button';
  const end = el('button', '', 'End');
  end.type = 'button';
  end.setAttribute('aria-label', 'End: jump to the last step');
  const scrub = el('div', 'rp-scrub');
  const range = el('input');
  range.type = 'range';
  range.min = '0';
  range.step = '1';
  range.setAttribute('aria-label', 'Step through the race');
  const out = el('output');
  scrub.append(range, out);
  controls.append(seedLabel);
  if (!reduce) controls.append(play);
  controls.append(back, fwd, end, scrub);

  const ledgers = el('div', 'rp-ledgers');
  function ledger(title: string, reserveArm: boolean) {
    const art = el('article', 'rp-ledger');
    art.append(el('h3', '', title));
    const figs = el('div', 'rp-figs');
    const bal = el('p', 'rp-bal');
    figs.append(bal);
    let held: HTMLParagraphElement | null = null;
    if (reserveArm) { held = el('p', 'rp-held'); figs.append(held); }
    art.append(figs, el('p', 'rp-figlabel', reserveArm ? 'available balance, and the amount on hold' : 'balance'));
    const svgNS = 'http://www.w3.org/2000/svg';
    const svg = document.createElementNS(svgNS, 'svg');
    svg.setAttribute('class', 'rp-spark');
    svg.setAttribute('viewBox', '0 0 400 86');
    svg.setAttribute('preserveAspectRatio', 'none');
    svg.setAttribute('aria-hidden', 'true');
    const zero = document.createElementNS(svgNS, 'line');
    zero.setAttribute('stroke', '#14213D');
    zero.setAttribute('stroke-width', '1');
    zero.setAttribute('vector-effect', 'non-scaling-stroke');
    const neg = document.createElementNS(svgNS, 'rect');
    neg.setAttribute('fill', '#F6E4DD');
    const path = document.createElementNS(svgNS, 'path');
    path.setAttribute('fill', 'none');
    path.setAttribute('stroke', reserveArm ? '#0F7B5F' : '#B42318');
    path.setAttribute('stroke-width', '2');
    path.setAttribute('vector-effect', 'non-scaling-stroke');
    svg.append(neg, zero, path);
    art.append(svg);
    const counts = el('dl', 'rp-counts');
    const mk = (label: string) => { const d = el('div'); const dt = el('dt', '', label); const dd = el('dd'); d.append(dt, dd); counts.append(d); return dd; };
    const cServed = mk('SERVED');
    const cRefused = mk('REFUSED 402');
    const cBelow = mk('charges below zero (OVERDRAWN)');
    art.append(counts);
    const rows = el('ol', 'rp-rows');
    rows.setAttribute('aria-label', `${title}: latest ledger lines`);
    art.append(rows);
    ledgers.append(art);
    return { bal, held, path, zero, neg, cServed, cRefused, cBelow, rows };
  }
  const L = ledger('Naive check-then-charge', false);
  const R = ledger('Reserve-and-settle', true);

  const readout = el('p', 'rp-readout');
  readout.setAttribute('aria-live', 'polite');
  const faults = el('div', 'rp-faults');
  const details = el('details', 'table-toggle rp-details');
  host.append(controls, ledgers, readout, faults, details);

  let seed = data.seeds[0];
  let tl = timeline(seed);
  let step = 0;
  let timer = 0;
  let heldPulsed = false;
  const total = () => tl.naive.length - 1;

  function spark(states: State[], upto: number, lo: number, hi: number) {
    const y = (v: number) => 80 - ((v - lo) / (hi - lo)) * 74;
    const N = total();
    let d = '';
    for (let i = 0; i <= upto; i++) d += (i ? 'L' : 'M') + ((i / N) * 400).toFixed(1) + ' ' + y(states[i].bal).toFixed(1);
    return { d, y0: y(0) };
  }

  function rowsFor(states: State[], upto: number, list: HTMLOListElement) {
    const recent: Row[] = [];
    for (let i = upto; i > 0 && recent.length < 6; i--) { const r = states[i].row; if (r) recent.push(r); }
    list.innerHTML = recent.map((r) => `<li><span>${r.text}</span>${r.status ? `<b class="tag ${tagFor(r.status)}">${r.status}</b>` : ''}</li>`).join('');
  }

  function phase() {
    return step === 0 ? 'before the requests arrive' : step <= seed.n ? `admission, request ${step} of ${seed.n}` : step < total() ? `completions, ${step - seed.n} of ${seed.n} streams finished` : 'all streams finished';
  }

  function announce() {
    const a = tl.naive[step], b = tl.reserve[step];
    readout.textContent = `Seed ${seed.seed}, ${phase()}. Naive balance ${rupees(a.bal)}, ${a.below} charges below zero. Reserve-and-settle available ${rupees(b.bal)}, ${rupees(b.held)} on hold, ${b.refused} refused.`;
  }

  function render(speak: boolean) {
    const a = tl.naive[step], b = tl.reserve[step];
    const lo = Math.min(seed.naive.final, 0) * 1.08;
    const hi = seed.balance * 1.08;
    for (const [V, states, s] of [[L, tl.naive, a], [R, tl.reserve, b]] as const) {
      const sp = spark(states, step, lo, hi);
      V.path.setAttribute('d', sp.d);
      V.zero.setAttribute('x1', '0'); V.zero.setAttribute('x2', '400');
      V.zero.setAttribute('y1', String(sp.y0)); V.zero.setAttribute('y2', String(sp.y0));
      V.neg.setAttribute('x', '0'); V.neg.setAttribute('width', '400');
      V.neg.setAttribute('y', String(sp.y0)); V.neg.setAttribute('height', String(Math.max(0, 86 - sp.y0)));
      V.bal.textContent = rupees(s.bal);
      V.bal.classList.toggle('neg', s.bal < 0);
      V.cServed.textContent = String(s.served);
      V.cRefused.textContent = String(s.refused);
      V.cBelow.textContent = String(s.below);
      rowsFor(states, step, V.rows);
    }
    if (R.held) {
      R.held.textContent = `${rupees(b.held)} on hold`;
      if (!heldPulsed && step === seed.n && timer) { heldPulsed = true; R.held.classList.add('pulse'); }
    }
    range.value = String(step);
    out.textContent = `step ${step} of ${total()}`;
    back.disabled = step === 0;
    fwd.disabled = end.disabled = step === total();
    // keep the visible read-out current; screen readers hear it only when stepping or paused
    readout.setAttribute('aria-live', timer ? 'off' : 'polite');
    if (speak || timer) announce();
  }

  function setSeed(s: Seed) {
    stop();
    seed = s;
    tl = timeline(s);
    step = 0;
    heldPulsed = false;
    R.held?.classList.remove('pulse');
    range.max = String(total());
    const f = s.faults;
    faults.innerHTML = `<p><b>Faults run, same seed.</b> ${f.sentTwice} idempotency keys were sent twice. Naive charged ${f.naiveChargedTwice} of them twice; reserve-and-settle charged ${f.reserveChargedTwice}. The customer with a tight balance ended ${f.naiveTight ? `${rupees(-f.naiveTight)} under naive` : 'at zero or above under naive'} and ${f.reserveTight ? rupees(-f.reserveTight) : `never below zero`} under reserve-and-settle. Source: <a href="${data.meta.blob}results/faults.json">results/faults.json</a>.</p>`;
    details.innerHTML = `<summary>Show seed ${s.seed}'s totals as a table</summary><table class="data"><thead><tr><th scope="col"></th><th scope="col">Naive</th><th scope="col">Reserve-and-settle</th></tr></thead><tbody>
      <tr><th scope="row">Opening balance</th><td>${rupees(s.balance)}</td><td>${rupees(s.balance)}</td></tr>
      <tr><th scope="row">Requests</th><td>${s.n}</td><td>${s.n}</td></tr>
      <tr><th scope="row">Served</th><td>${s.naive.served}</td><td>${s.reserve.served}</td></tr>
      <tr><th scope="row">Refused 402</th><td>${s.naive.refused}</td><td>${s.reserve.refused}</td></tr>
      <tr><th scope="row">Charged</th><td>${rupees(s.naive.charged)}</td><td>${rupees(s.reserve.charged)}</td></tr>
      <tr><th scope="row">Charges below zero</th><td>${s.naive.below}</td><td>${s.reserve.below}</td></tr>
      <tr><th scope="row">Closing balance</th><td>${rupees(s.naive.final)}</td><td>${rupees(s.reserve.final)}</td></tr>
      <tr><th scope="row">Hold per request (re-enacted)</th><td>none</td><td>${rupees(s.reserve.hold)}</td></tr>
    </tbody></table>`;
    render(true);
  }

  function stop() {
    if (timer) { clearInterval(timer); timer = 0; }
    readout.setAttribute('aria-live', 'polite');
    play.textContent = 'Play';
    play.setAttribute('aria-pressed', 'false');
  }
  function go(to: number, speak = true) {
    step = Math.max(0, Math.min(total(), to));
    render(speak);
  }

  play.addEventListener('click', () => {
    if (timer) { stop(); announce(); return; }
    if (step >= total()) go(0, false);
    play.textContent = 'Pause';
    play.setAttribute('aria-pressed', 'true');
    timer = window.setInterval(() => {
      if (step >= total()) { stop(); render(true); return; }
      // admission is instant in reality; move through it faster than the streams
      go(step + (step < seed.n ? 4 : 2), false);
    }, 45);
  });
  back.addEventListener('click', () => { stop(); go(step - 1); });
  fwd.addEventListener('click', () => { stop(); go(step + 1); });
  end.addEventListener('click', () => { stop(); go(total()); });
  range.addEventListener('input', () => { stop(); go(Number(range.value)); });
  seedSel.addEventListener('change', () => setSeed(data.seeds.find((s) => String(s.seed) === seedSel.value) || data.seeds[0]));

  setSeed(seed);
}
