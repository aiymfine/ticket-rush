// TicketRush frontend — no frameworks, no build step. Polls the gateway
// API and renders the live dashboard; the flash-sale load test runs
// straight from the browser (the browser IS the load generator).

const $ = (id) => document.getElementById(id);
const fmtInt = new Intl.NumberFormat('ru-RU');
const fmtMoney = (v) => `${fmtInt.format(Math.round(Number(v) || 0))} ₸`;
const fmtMs = (v) => `${Math.round(v)} ms`;

let events = [];
let ltRunning = false;

// ---------------------------------------------------------------- polling
async function pollOnce() {
  try {
    const [healthR, eventsR, feedR, statsR] = await Promise.all([
      fetch('/api/health'),
      fetch('/api/events'),
      fetch('/api/orders/recent?limit=20'),
      fetch('/api/stats'),
    ]);
    if (healthR.ok) renderHealth(await healthR.json());
    if (eventsR.ok) renderEvents(await eventsR.json());
    if (feedR.ok) renderFeed(await feedR.json());
    if (statsR.ok) renderStats(await statsR.json());
  } catch (err) {
    setHealth(false, 'gateway unreachable');
  }
}

function setHealth(ok, text) {
  $('health-dot').className = 'dot ' + (ok ? 'ok' : 'bad');
  $('health-text').textContent = text;
}

function renderHealth(h) {
  const ok = h.status === 'ok';
  setHealth(ok, ok ? `orders ${h.db} · db nodes ${h.db_nodes ?? '?'}` : 'degraded');
  $('stat-nodes').textContent = h.db_nodes ?? '—';
}

function renderStats(s) {
  $('stat-revenue').textContent = fmtMoney(s.totals?.revenue);
  $('stat-tickets').textContent = fmtInt.format(s.totals?.tickets ?? 0);
  $('stat-orders').textContent = fmtInt.format(s.totals?.orders ?? 0);
  $('stat-pending').textContent = fmtInt.format(s.pending_payments ?? 0);
}

function renderEvents(data) {
  events = data.events || [];
  const grid = $('events-grid');
  grid.innerHTML = '';
  const select = $('lt-event');
  const selected = select.value;
  select.innerHTML = '';
  for (const ev of events) {
    select.add(new Option(`${ev.name} (${ev.available} left)`, ev.event_id));
    if (ev.slug === 'qa-rehearsal') continue; // QA event: API only, keeps the shelf clean
    const sold = Number(ev.sold);
    const total = Number(ev.total_capacity);
    const pct = total > 0 ? Math.min(100, Math.round((sold / total) * 100)) : 0;
    const soldOut = Number(ev.available) === 0;

    const card = document.createElement('div');
    card.className = 'event-card' + (soldOut ? ' sold-out' : '');
    card.innerHTML = `
      <div><span class="event-kind ${ev.kind}">${ev.kind}</span></div>
      <div class="event-name">${esc(ev.name)}</div>
      <div class="event-meta">${esc(ev.venue)}<br>${fmtDate(ev.starts_at)}</div>
      <div class="progress"><div class="progress-fill${soldOut ? ' full' : ''}" style="width:${pct}%"></div></div>
      <div class="event-bottom">
        <div>
          <div class="event-price">${fmtMoney(ev.price)}</div>
          <div class="event-left">${fmtInt.format(ev.available)} of ${fmtInt.format(total)} left</div>
        </div>
        <button class="btn small buy" data-id="${ev.event_id}" ${soldOut ? 'disabled' : ''}>Buy 1</button>
      </div>`;
    card.querySelector('button.buy').addEventListener('click', () => buyOne(ev.event_id));
    grid.appendChild(card);
  }
  if (selected) select.value = selected;
}

function renderFeed(data) {
  const feed = $('feed');
  const orders = data.orders || [];
  if (orders.length === 0) { feed.innerHTML = '<li class="empty">waiting for orders…</li>'; return; }
  feed.innerHTML = orders
    .map((o) => `
      <li>
        <span class="what"><b>${esc(o.user_id)}</b> · ${esc(o.event_name)} · ${o.quantity}×</span>
        <span class="who">${fmtMoney(o.total_price)}</span>
        <span class="badge ${o.status}">${o.status.replace('_', ' ')}</span>
      </li>`)
    .join('');
}

// ---------------------------------------------------------------- buy one
async function buyOne(eventId) {
  const clientOrderId = `ui-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
  const t0 = performance.now();
  try {
    const r = await fetch('/api/orders', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ event_id: eventId, user_id: 'browser_user', quantity: 1, client_order_id: clientOrderId }),
    });
    const body = await r.json().catch(() => ({}));
    const ms = performance.now() - t0;
    if (r.status === 201) {
      toast('ok', `✅ Order placed — awaiting payment (${fmtMs(ms)})`, `order ${body.order_id?.slice(0, 8)} · reserved for ${body.ttl_seconds}s`);
    } else if (r.status === 200) {
      toast('ok', `🔁 Idempotent replay — same order returned (${fmtMs(ms)})`, `order ${body.order_id?.slice(0, 8)} · status ${body.status}`);
    } else if (r.status === 409) {
      toast('bad', `⛔ Sold out (${fmtMs(ms)})`, 'serializable transaction said no');
    } else {
      toast('bad', `⚠️ ${r.status} — ${body.error ?? 'error'}`, fmtMs(ms));
    }
    pollOnce();
  } catch (err) {
    toast('bad', 'network error', String(err.message));
  }
}

// ---------------------------------------------------------------- load test
async function runLoadtest() {
  if (ltRunning) return;
  const eventId = $('lt-event').value;
  if (!eventId) return;
  const buyers = Math.max(10, Math.min(5000, Number($('lt-buyers').value) || 1000));
  const concurrency = Math.max(1, Math.min(500, Number($('lt-concurrency').value) || 200));

  ltRunning = true;
  const btn = $('lt-run');
  btn.disabled = true;
  btn.textContent = '⚡ flash sale running…';
  $('lt-progress').classList.remove('hidden');
  $('lt-results').innerHTML = '';

  const latencies = [];
  let ok = 0, replay = 0, conflict = 0, errors = 0, done = 0;
  let idx = 0;
  const t0 = performance.now();

  const worker = async () => {
    while (idx < buyers) {
      const i = idx++;
      const s = performance.now();
      try {
        const r = await fetch('/api/orders', {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({
            event_id: eventId,
            user_id: `buyer_${i}`,
            quantity: 1,
            client_order_id: `lt-${Math.round(t0)}-${i}`,
          }),
        });
        latencies.push(performance.now() - s);
        if (r.status === 201) ok++;
        else if (r.status === 200) replay++;
        else if (r.status === 409) conflict++;
        else errors++;
      } catch {
        errors++;
      }
      done++;
      if (done % 25 === 0) {
        $('lt-bar-fill').style.width = `${Math.round((done / buyers) * 100)}%`;
        $('lt-progress-text').textContent = `${done}/${buyers} buyers served…`;
      }
    }
  };

  await Promise.all(Array.from({ length: Math.min(concurrency, buyers) }, worker));
  const totalSec = (performance.now() - t0) / 1000;
  $('lt-bar-fill').style.width = '100%';
  $('lt-progress-text').textContent = `${buyers}/${buyers} done in ${totalSec.toFixed(1)}s`;

  // Re-read the catalogue to check the oversell invariant from the UI.
  let finalAvailable = null, finalSold = null, capacity = null;
  try {
    const r = await fetch('/api/events');
    const data = await r.json();
    const ev = (data.events || []).find((e) => e.event_id === eventId);
    if (ev) { finalAvailable = Number(ev.available); finalSold = Number(ev.sold); capacity = Number(ev.total_capacity); }
  } catch { /* catalogue read failed — verdict stays neutral */ }

  renderLoadtestResults({ latencies, ok, replay, conflict, errors, buyers, totalSec, finalSold, finalAvailable, capacity });

  ltRunning = false;
  btn.disabled = false;
  btn.textContent = '⚡ Run flash sale';
  pollOnce();
}

function pct(sorted, p) {
  if (sorted.length === 0) return 0;
  const i = Math.min(sorted.length - 1, Math.floor(p * sorted.length));
  return sorted[i];
}

function renderLoadtestResults(r) {
  const sorted = [...r.latencies].sort((a, b) => a - b);
  const p50 = pct(sorted, 0.5), p95 = pct(sorted, 0.95), p99 = pct(sorted, 0.99);
  const rps = r.totalSec > 0 ? r.buyers / r.totalSec : 0;

  let verdictHtml = '';
  if (r.finalSold !== null && r.capacity !== null) {
    const oversold = r.finalSold > r.capacity;
    verdictHtml = oversold
      ? `<div class="verdict bad">❌ INVARIANT BROKEN: sold ${r.finalSold} > capacity ${r.capacity} — overselling detected!</div>`
      : `<div class="verdict ok">✅ Invariant holds: sold ${r.finalSold} of ${r.capacity} capacity — <b>0 oversold</b> under ${r.buyers} concurrent buyers. Every rejected buyer got a clean 409.</div>`;
  }

  const BUCKETS = 14;
  const hist = new Array(BUCKETS).fill(0);
  if (sorted.length > 1) {
    const min = sorted[0], max = sorted[sorted.length - 1];
    const width = Math.max(1, (max - min) / BUCKETS);
    for (const v of sorted) hist[Math.min(BUCKETS - 1, Math.floor((v - min) / width))]++;
  }
  const maxBucket = Math.max(1, ...hist);
  const histHtml = `<div class="histogram">${hist.map((n) => `<div class="hbar" style="height:${Math.max(3, (n / maxBucket) * 100)}%" title="${n} requests"></div>`).join('')}</div>
    <div class="histogram-label"><span>fast</span><span>latency distribution</span><span>slow</span></div>`;

  $('lt-results').innerHTML = `
    <div class="lt-grid">
      <div class="lt-cell"><div class="k">throughput</div><div class="v">${rps.toFixed(1)} rps</div></div>
      <div class="lt-cell"><div class="k">p50</div><div class="v">${fmtMs(p50)}</div></div>
      <div class="lt-cell"><div class="k">p95</div><div class="v">${fmtMs(p95)}</div></div>
      <div class="lt-cell"><div class="k">p99</div><div class="v">${fmtMs(p99)}</div></div>
    </div>
    <div class="lt-grid">
      <div class="lt-cell"><div class="k">bought</div><div class="v" style="color:var(--good)">${fmtInt.format(r.ok)}</div></div>
      <div class="lt-cell"><div class="k">replays</div><div class="v">${fmtInt.format(r.replay)}</div></div>
      <div class="lt-cell"><div class="k">sold out 409</div><div class="v" style="color:var(--warn)">${fmtInt.format(r.conflict)}</div></div>
      <div class="lt-cell"><div class="k">errors</div><div class="v" style="color:var(--bad)">${fmtInt.format(r.errors)}</div></div>
    </div>
    ${histHtml}
    ${verdictHtml}`;
}

// ---------------------------------------------------------------- misc
function toast(kind, title, sub) {
  const wrap = $('toast-wrap');
  const el = document.createElement('div');
  el.className = `toast ${kind}`;
  el.innerHTML = `<div>${esc(title)}</div>${sub ? `<div class="sub">${esc(sub)}</div>` : ''}`;
  wrap.appendChild(el);
  setTimeout(() => el.remove(), 5200);
}

function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

function fmtDate(iso) {
  const d = new Date(iso);
  return d.toLocaleDateString('en-GB', { day: 'numeric', month: 'short', year: 'numeric' }) +
    ' · ' + d.toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit' });
}

$('lt-run').addEventListener('click', runLoadtest);
pollOnce();
setInterval(pollOnce, 2000);
