// Build-time HTML fragments (SVG charts and tables) rendered from public/data/site.json.
// Used by the Vite plugin so the hero and the result charts work with no JavaScript.

const esc = (s) => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const rupees = (paise) => (paise < 0 ? '−' : '') + '₹' + (Math.abs(paise) / 100).toFixed(2);

function parseRupees(s) {
  const neg = s.startsWith('−');
  return (neg ? -1 : 1) * Math.round(parseFloat(s.replace(/[^\d.]/g, '')) * 100);
}

// Closing balance of every seed on one number line: naive below zero, reserve above.
function heroOne(site, W) {
  const rows = site.seedsTable;
  const small = W < 500;
  const H = 300, padL = small ? 4 : 24, padR = small ? 8 : 24;
  const naive = rows.map((r) => parseRupees(r.naiveFinal));
  const reserve = rows.map((r) => parseRupees(r.reserveFinal));
  const open = rows.map((r) => parseRupees(r.balance));
  const lo = Math.floor(Math.min(...naive) / 500) * 500 - 200;
  const hi = Math.ceil(Math.max(...open) / 500) * 500 + 200;
  const x = (p) => padL + ((p - lo) / (hi - lo)) * (W - padL - padR);
  const yN = 196, yR = 92, yAxis = 250;
  const ticks = [];
  const stepT = small ? 1000 : 500;
  for (let t = Math.ceil(lo / stepT) * stepT; t <= hi; t += stepT) ticks.push(t);
  const parts = [];
  parts.push(`<rect x="${padL}" y="40" width="${x(0) - padL}" height="${yAxis - 40}" fill="var(--red-wash)"/>`);
  parts.push(`<line x1="${x(0)}" x2="${x(0)}" y1="40" y2="${yAxis}" stroke="var(--ink)" stroke-width="1.5"/>`);
  parts.push(`<text x="${padL + 6}" y="58" class="svg-label red">${small ? 'below zero' : 'below zero: money the customer never had'}</text>`);
  // opening balances band
  const oMin = Math.min(...open), oMax = Math.max(...open);
  parts.push(`<rect x="${x(oMin)}" y="40" width="${Math.max(2, x(oMax) - x(oMin))}" height="${yAxis - 40}" fill="var(--rule-soft)"/>`);
  parts.push(`<text x="${x(oMax) - 4}" y="34" text-anchor="end" class="svg-label">opening balance ${esc(rupees(oMin))}–${esc(rupees(oMax))}</text>`);
  // rows
  parts.push(`<text x="${small ? x(0) + 6 : x(oMax) + 8}" y="${yR - 22}" class="svg-row green">reserve-and-settle</text>`);
  parts.push(`<text x="${padL + 6}" y="${yN - 22}" class="svg-row red">naive check-then-charge</text>`);
  rows.forEach((r, i) => {
    const dy = (i - 2) * 5;
    parts.push(`<line x1="${x(open[i])}" x2="${x(reserve[i])}" y1="${yR + dy}" y2="${yR + dy}" stroke="var(--green)" stroke-width="1" opacity=".55"/>`);
    parts.push(`<circle cx="${x(reserve[i])}" cy="${yR + dy}" r="4.5" fill="var(--green)"><title>seed ${r.seed}: closes at ${esc(r.reserveFinal)}</title></circle>`);
    parts.push(`<line x1="${x(open[i])}" x2="${x(naive[i])}" y1="${yN + dy}" y2="${yN + dy}" stroke="var(--red)" stroke-width="1" opacity=".55"/>`);
    parts.push(`<rect x="${x(naive[i]) - 4}" y="${yN + dy - 4}" width="8" height="8" fill="var(--red)"><title>seed ${r.seed}: closes at ${esc(r.naiveFinal)}</title></rect>`);
  });
  const nMin = Math.min(...naive), nMax = Math.max(...naive);
  parts.push(`<text x="${padL + 6}" y="${yN + 38}" class="svg-fig red">${esc(rupees(nMin))} to ${esc(rupees(nMax))}</text>`);
  const rMin = Math.min(...reserve), rMax = Math.max(...reserve);
  parts.push(small
    ? `<text x="${W - padR}" y="${yR + 34}" text-anchor="end" class="svg-fig svg-fig-m green"><tspan x="${W - padR}">${esc(rupees(rMin))} to ${esc(rupees(rMax))}</tspan><tspan x="${W - padR}" dy="20">left</tspan></text>`
    : `<text x="${x(oMax) + 8}" y="${yR + 8}" class="svg-fig green">${esc(rupees(rMin))} to ${esc(rupees(rMax))} left</text>`);
  // axis
  parts.push(`<line x1="${padL}" x2="${W - padR}" y1="${yAxis}" y2="${yAxis}" stroke="var(--rule)"/>`);
  for (const t of ticks) {
    parts.push(`<line x1="${x(t)}" x2="${x(t)}" y1="${yAxis}" y2="${yAxis + 5}" stroke="var(--rule)"/>`);
    parts.push(`<text x="${x(t)}" y="${yAxis + 20}" text-anchor="middle" class="svg-tick">${esc(rupees(t).replace('.00', ''))}</text>`);
  }
  parts.push(`<text x="${W - padR}" y="${yAxis + 40}" text-anchor="end" class="svg-tick">closing balance, each mark one seed</text>`);
  const id = small ? 'm' : 'd';
  return `<svg viewBox="0 0 ${W} ${H + 4}" role="img" aria-labelledby="hero-${id}-t hero-${id}-d" class="chart hero-chart chart-${id}"><title id="hero-${id}-t">Closing balance after the overdraw run, five seeds</title><desc id="hero-${id}-d">Naive check-then-charge closes between ${esc(rupees(nMin))} and ${esc(rupees(nMax))} in every seed. Reserve-and-settle closes between ${esc(rupees(rMin))} and ${esc(rupees(rMax))}, never below zero.</desc>${parts.join('')}</svg>`;
}

export const heroSvg = (site) => heroOne(site, 760) + heroOne(site, 360);

export function seedsTable(site) {
  const head = '<tr><th scope="col">Seed</th><th scope="col">Opening balance</th><th scope="col">Naive: closing</th><th scope="col">Naive: charges below zero</th><th scope="col">Reserve: closing</th><th scope="col">Reserve: served of 200</th></tr>';
  const body = site.seedsTable.map((r) => `<tr><td>${r.seed}</td><td>${esc(r.balance)}</td><td>${esc(r.naiveFinal)}</td><td>${r.naiveBelow}</td><td>${esc(r.reserveFinal)}</td><td>${r.reserveServed}</td></tr>`).join('');
  return `<table class="data"><thead>${head}</thead><tbody>${body}</tbody></table>`;
}

// Prompt tokens the provider billed minus what the gateway estimated, per request.
function groqOne(site, W) {
  const d = site.liveDeltas;
  const small = W < 500;
  const H = 230, padL = 8, padR = 12;
  const all = [...d.groq, ...d.gemini, ...d.geminiRun1];
  const lo = Math.min(-16, Math.min(...all) - 4), hi = Math.max(...all) + 8;
  const x = (v) => padL + ((v - lo) / (hi - lo)) * (W - padL - padR);
  const rows = [
    { label: 'Groq gpt-oss-120b', vals: d.groq, cls: 'red', shape: 'rect' },
    { label: 'Gemini, run 2', vals: d.gemini, cls: 'ink', shape: 'circle' },
    { label: 'Gemini, run 1', vals: d.geminiRun1, cls: 'ink', shape: 'circle' },
  ];
  const parts = [];

  parts.push(`<text x="${x(0) + 5}" y="${H - 46}" class="svg-tick">estimate exact</text>`);
  rows.forEach((r, i) => {
    const y = 58 + i * 52;
    const vmin0 = Math.min(...r.vals), vmax0 = Math.max(...r.vals);
    const txt0 = vmin0 === vmax0 ? `${vmin0 > 0 ? '+' : ''}${vmin0} on all ${r.vals.length}` : `${vmin0} to ${vmax0} on ${r.vals.length}`;
    parts.push(`<text x="${padL}" y="${y - 20}" class="svg-row">${esc(r.label)}: <tspan class="${r.cls === 'red' ? 'red' : ''}">${esc(txt0)}</tspan></text>`);
    parts.push(`<line x1="${padL}" x2="${W - padR}" y1="${y + 14}" y2="${y + 14}" stroke="var(--rule-soft)"/>`);
    parts.push(`<line x1="${x(0)}" x2="${x(0)}" y1="${y - 12}" y2="${y + 14}" stroke="var(--ink)"/>`);
    const counts = new Map();
    r.vals.forEach((v) => {
      const k = counts.get(v) || 0;
      counts.set(v, k + 1);
      const cy = y - 8 + (k % 5) * 4;
      const cx = x(v) + Math.floor(k / 5) * 4 - 8;
      parts.push(r.shape === 'rect'
        ? `<rect x="${cx - 2.5}" y="${cy - 2.5}" width="5" height="5" class="fill-${r.cls}"/>`
        : `<circle cx="${cx}" cy="${cy}" r="2.6" class="fill-${r.cls}"/>`);
    });
  });
  parts.push(`<line x1="${padL}" x2="${W - padR}" y1="${H - 40}" y2="${H - 40}" stroke="var(--rule)"/>`);
  const st = small ? 32 : 16;
  for (let t = Math.ceil(lo / st) * st; t <= hi; t += st) {
    parts.push(`<text x="${x(t)}" y="${H - 22}" text-anchor="middle" class="svg-tick">${t > 0 ? '+' : ''}${t}</text>`);
  }
  parts.push(`<text x="${W - padR}" y="${H - 4}" text-anchor="end" class="svg-tick">prompt tokens billed minus estimated, per request</text>`);
  const id = small ? 'm' : 'd';
  return `<svg viewBox="0 0 ${W} ${H}" role="img" aria-labelledby="groq-${id}" class="chart chart-${id}"><title id="groq-${id}">Groq billed ${d.groq[0]} more prompt tokens than estimated on every request; Gemini billed a few fewer</title>${parts.join('')}</svg>`;
}

export const groqSvg = (site) => groqOne(site, 720) + groqOne(site, 360);

export function groqTable(site) {
  const d = site.liveDeltas;
  const row = (label, vals) => `<tr><th scope="row">${esc(label)}</th><td>${vals.length}</td><td>${vals.map((v) => (v > 0 ? '+' : '') + v).join(', ')}</td></tr>`;
  return `<table class="data"><thead><tr><th scope="col">Deployment</th><th scope="col">Requests</th><th scope="col">Billed minus estimated prompt tokens</th></tr></thead><tbody>${row('Groq gpt-oss-120b (run 2)', d.groq)}${row('Gemini Flash-Lite (run 2)', d.gemini)}${row('Gemini Flash-Lite (run 1)', d.geminiRun1)}</tbody></table>`;
}

// Index speed-up: median query time with and without each index, log scale.
function indexOne(site, W) {
  const ix = site.index;
  const small = W < 500;
  const H = 210, padL = 8, padR = small ? 118 : 150;
  const lo = Math.log10(0.2), hi = Math.log10(400);
  const x = (v) => padL + ((Math.log10(v) - lo) / (hi - lo)) * (W - padL - padR);
  const rows = [
    { label: 'Customer balance', w: ix.balance.with, wo: ix.balance.without },
    { label: '30-day invoice', w: ix.invoice.with, wo: ix.invoice.without },
  ];
  const fmt = (v) => (v >= 10 ? Math.round(v) : v.toFixed(2)) + ' ms';
  const parts = [];
  (small ? [1, 10, 100] : [0.3, 1, 3, 10, 30, 100, 300]).forEach((t) => {
    parts.push(`<line x1="${x(t)}" x2="${x(t)}" y1="14" y2="${H - 34}" stroke="var(--rule-soft)"/>`);
    parts.push(`<text x="${x(t)}" y="${H - 18}" text-anchor="middle" class="svg-tick">${t} ms</text>`);
  });
  rows.forEach((r, i) => {
    const y = 34 + i * 76;
    parts.push(`<text x="${padL}" y="${y - 8}" class="svg-row">${esc(r.label)}</text>`);
    parts.push(`<rect x="${padL}" y="${y}" width="${x(r.wo) - padL}" height="14" fill="var(--rule)"/>`);
    parts.push(`<text x="${x(r.wo) + 6}" y="${y + 11}" class="svg-fig-sm">${fmt(r.wo)} without</text>`);
    parts.push(`<rect x="${padL}" y="${y + 20}" width="${x(r.w) - padL}" height="14" fill="var(--green)"/>`);
    parts.push(`<text x="${x(r.w) + 6}" y="${y + 31}" class="svg-fig-sm green">${fmt(r.w)} with the index</text>`);
  });
  parts.push(`<text x="${W - 4}" y="${H - 2}" text-anchor="end" class="svg-tick">median of 30 runs, log scale</text>`);
  const id = small ? 'm' : 'd';
  return `<svg viewBox="0 0 ${W} ${H}" role="img" aria-labelledby="ix-${id}" class="chart chart-${id}"><title id="ix-${id}">Median query time with and without the index, on a two-million-posting ledger</title>${parts.join('')}</svg>`;
}

export const indexSvg = (site) => indexOne(site, 720) + indexOne(site, 360);

export function indexTable(site) {
  const ix = site.index;
  return `<table class="data"><thead><tr><th scope="col">Query</th><th scope="col">With index (median ms)</th><th scope="col">Without (median ms)</th></tr></thead><tbody><tr><th scope="row">Customer balance</th><td>${ix.balance.with}</td><td>${ix.balance.without}</td></tr><tr><th scope="row">30-day invoice</th><td>${ix.invoice.with}</td><td>${ix.invoice.without}</td></tr></tbody></table>`;
}

export const fragments = { hero: heroSvg, seeds: seedsTable, groq: groqSvg, groqTable, index: indexSvg, indexTable };
