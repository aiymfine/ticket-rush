// Follower-reads probe: while a write storm runs, compares three read
// modes on the catalogue endpoint:
//   strong   — leaseholder read (always current)
//   ?stale=1 — follower read with bounded staleness (any replica)
//   ?lag=5   — historical read 5s in the past (MVCC time travel)
// Prints how far each mode can lag behind the strong read — the
// freshness/scale trade-off of replicated reads, measured.
//
//   docker compose run --rm --entrypoint node node-base scripts/follower_reads_probe.mjs
const args = process.argv.slice(2);
const opt = (name, def) => {
  const i = args.indexOf(`--${name}`);
  return i >= 0 && args[i + 1] ? args[i + 1] : def;
};
const BASE = opt('url', 'http://gateway:8080');
const SLUG = opt('event', 'dq-steppe');
const BUYERS = Number(opt('buyers', 400));
const CONCURRENCY = Number(opt('concurrency', 60));
const SECONDS = Number(opt('seconds', 30));

async function getJson(url) {
  const r = await fetch(url);
  return r.json();
}

async function soldOf(url, slug) {
  const data = await getJson(url);
  const ev = (data.events || []).find((e) => e.slug === slug);
  return ev ? Number(ev.sold) : null;
}

async function main() {
  const cat = await getJson(`${BASE}/api/events`);
  const ev = (cat.events || []).find((e) => e.slug === SLUG);
  if (!ev) {
    console.error(`[probe] event ${SLUG} not found`);
    process.exit(2);
  }
  console.log(`[probe] event=${SLUG} capacity=${ev.total_capacity} buyers=${BUYERS} concurrency=${CONCURRENCY} duration=${SECONDS}s`);

  // Background write storm (the browser load test in CLI form).
  let idx = 0;
  const t0 = Date.now();
  const worker = async () => {
    while (idx < BUYERS) {
      const i = idx++;
      try {
        await fetch(`${BASE}/api/orders`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({
            event_id: ev.event_id,
            user_id: `probe_${i}`,
            quantity: 1,
            client_order_id: `probe-${t0}-${i}`,
          }),
        });
      } catch { /* counted as load, not part of the read experiment */ }
    }
  };
  const workers = Array.from({ length: Math.min(CONCURRENCY, BUYERS) }, worker);
  // Do not await: run the storm while probing.

  const samples = [];
  const deadline = Date.now() + SECONDS * 1000;
  while (Date.now() < deadline && idx < BUYERS) {
    const [strong, follower, historical] = await Promise.all([
      soldOf(`${BASE}/api/events`, SLUG).catch(() => null),
      soldOf(`${BASE}/api/events?stale=1`, SLUG).catch(() => null),
      soldOf(`${BASE}/api/events?lag=5`, SLUG).catch(() => null),
    ]);
    samples.push({
      ts: new Date().toISOString(),
      strong,
      follower,
      historical,
      follower_lag: strong !== null && follower !== null ? strong - follower : null,
      historical_lag: strong !== null && historical !== null ? strong - historical : null,
    });
    console.log(`[probe] strong=${strong} follower=${follower} (lag ${strong - follower}) historical=${historical} (lag ${strong - historical})`);
    await new Promise((r) => setTimeout(r, 600));
  }
  await Promise.all(workers);

  const lags = (key) => samples.map((s) => s[key]).filter((v) => v !== null && v !== undefined);
  const max = (arr) => arr.reduce((m, v) => Math.max(m, v), 0);
  const avg = (arr) => (arr.length ? +(arr.reduce((a, v) => a + v, 0) / arr.length).toFixed(2) : 0);

  const report = {
    event: SLUG,
    samples: samples.length,
    follower_read: { max_lag_tickets: max(lags('follower_lag')), avg_lag_tickets: avg(lags('follower_lag')) },
    historical_read_5s: { max_lag_tickets: max(lags('historical_lag')), avg_lag_tickets: avg(lags('historical_lag')) },
  };
  console.log('\n[probe] ===== REPORT =====');
  console.log(JSON.stringify(report, null, 2));
  process.exit(0);
}

main().catch((err) => {
  console.error('[probe] FATAL:', err);
  process.exit(1);
});
