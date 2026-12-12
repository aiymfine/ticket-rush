// TicketRush load test — the CLI twin of the browser flash-sale button.
// Runs from inside the compose network or from the host against the
// exposed gateway. Reports throughput / percentiles / status counts and
// verifies the oversell invariant. Exit code 1 if overselling happened.
//
//   node scripts/loadtest.mjs --url http://gateway:8080 --event flash-neon \
//        --buyers 1000 --concurrency 200 [--quantity 1]
const args = process.argv.slice(2);
const opt = (name, def) => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 && args[i + 1] ? args[i + 1] : def;
};
const BASE = opt('url', 'http://gateway:8080');
const SLUG = opt('event', 'flash-neon');
const BUYERS = Number(opt('buyers', 1000));
const CONCURRENCY = Number(opt('concurrency', 200));
const QUANTITY = Number(opt('quantity', 1));

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function pct(sorted, p) {
  if (!sorted.length) return 0;
  return sorted[Math.min(sorted.length - 1, Math.floor(p * sorted.length))];
}

async function getJson(url) {
  const r = await fetch(url);
  const body = await r.json().catch(() => ({}));
  return { status: r.status, body };
}

async function main() {
  console.log(`[loadtest] target=${BASE} event=${SLUG} buyers=${BUYERS} concurrency=${CONCURRENCY} qty=${QUANTITY}`);

  const cat = await getJson(`${BASE}/api/events`);
  const ev = (cat.body.events || []).find((e) => e.slug === SLUG);
  if (!ev) {
    console.error(`[loadtest] event "${SLUG}" not found; available: ${(cat.body.events || []).map((e) => e.slug).join(', ')}`);
    process.exit(2);
  }
  console.log(`[loadtest] event: ${ev.name} — capacity ${ev.total_capacity}, available ${ev.available}, price ${ev.price}`);

  const metricsBefore = await getJson(`${BASE}/api/metrics`).catch(() => ({ body: {} }));

  const latencies = [];
  const statusCounts = {};
  let done = 0;
  let idx = 0;
  const t0 = Date.now();

  const worker = async () => {
    while (idx < BUYERS) {
      const i = idx++;
      const s = Date.now();
      try {
        const r = await fetch(`${BASE}/api/orders`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({
            event_id: ev.event_id,
            user_id: `buyer_${i}`,
            quantity: QUANTITY,
            client_order_id: `lt-${Math.round(t0)}-${i}`,
          }),
        });
        latencies.push(Date.now() - s);
        statusCounts[r.status] = (statusCounts[r.status] || 0) + 1;
      } catch (err) {
        statusCounts['network'] = (statusCounts['network'] || 0) + 1;
      }
      done++;
      if (done % 200 === 0) console.log(`[loadtest]   ${done}/${BUYERS}`);
    }
  };

  await Promise.all(Array.from({ length: Math.min(CONCURRENCY, BUYERS) }, worker));
  const totalSec = (Date.now() - t0) / 1000;

  // Final inventory: retry briefly — right after a load wave a service
  // may be mid-restart (E2/E8 deliberately crash things mid-run). A
  // vacuous zeros-report is worse than a late one.
  let evAfter;
  for (let i = 0; i < 5 && !evAfter; i++) {
    const catAfter = await getJson(`${BASE}/api/events`).catch(() => ({ body: {} }));
    evAfter = (catAfter.body.events || []).find((e) => e.slug === SLUG);
    if (!evAfter) await sleep(2000);
  }
  const sold = Number(evAfter?.sold ?? 0);
  const capacity = Number(evAfter?.total_capacity ?? 0);
  const available = Number(evAfter?.available ?? 0);
  const oversold = sold > capacity;

  const metricsAfter = await getJson(`${BASE}/api/metrics`).catch(() => ({ body: {} }));
  const retriesDelta = (metricsAfter.body.txn_retries ?? 0) - (metricsBefore.body.txn_retries ?? 0);

  const sorted = [...latencies].sort((a, b) => a - b);
  const report = {
    event: SLUG,
    buyers: BUYERS,
    concurrency: CONCURRENCY,
    duration_s: +totalSec.toFixed(1),
    throughput_rps: +(BUYERS / totalSec).toFixed(2),
    p50_ms: Math.round(pct(sorted, 0.5)),
    p95_ms: Math.round(pct(sorted, 0.95)),
    p99_ms: Math.round(pct(sorted, 0.99)),
    status_counts: statusCounts,
    txn_retries_server_side: retriesDelta,
    final: { sold, capacity, available },
    oversold,
  };

  console.log('\n[loadtest] ===== REPORT =====');
  console.log(JSON.stringify(report, null, 2));
  console.log(`[loadtest] invariant: sold=${sold} ≤ capacity=${capacity} → ${oversold ? 'BROKEN ✗' : 'OK ✓'}`);
  process.exit(oversold ? 1 : 0);
}

main().catch((err) => {
  console.error('[loadtest] FATAL:', err);
  process.exit(1);
});
