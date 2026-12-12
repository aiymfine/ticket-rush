// TicketRush smoke test — end-to-end functional verification.
// Runs INSIDE the compose network:
//   docker compose run --rm --entrypoint node \
//     -e DATABASE_URL="postgres://root@crdb-1:26257/ticket_rush?sslmode=disable" \
//     -e SMOKE_BASE_URL="http://gateway:8080" \
//     node-base scripts/smoke.mjs
// Covers: health, catalogue, order placement, idempotency, payment
// confirmation, negative cases, reservation expiry, poison → DLQ,
// duplicate delivery, inventory invariant.
import pg from 'pg';

// CRDB's INT is 64-bit; node-pg returns int8 as strings. Parse as
// numbers so assertions compare numbers to numbers.
pg.types.setTypeParser(20 /* int8 */, (v) => (v === null ? null : Number(v)));

import { createKafka, connectProducer } from '../services/common/kafka.mjs';
import { PaymentResult } from '../services/common/proto.mjs';

const BASE = process.env.SMOKE_BASE_URL || 'http://gateway:8080';
const ORDERS = process.env.ORDERS_DIRECT || 'http://orders:8081';
const PAYMENTS = process.env.PAYMENTS_DIRECT || 'http://payments:8082';
const QA_SLUG = 'qa-rehearsal';

let passed = 0;
let failed = 0;
function check(name, ok, detail = '') {
  console.log(`${ok ? '  ✓' : '  ✗'} ${name}${detail ? ` — ${detail}` : ''}`);
  ok ? passed++ : failed++;
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function getJson(url, opts) {
  const r = await fetch(url, opts);
  const body = await r.json().catch(() => ({}));
  return { status: r.status, body };
}
async function post(url, body) {
  return getJson(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
}

async function waitFor(fn, { timeoutMs = 20000, intervalMs = 500 } = {}) {
  const t0 = Date.now();
  for (;;) {
    if (await fn()) return true;
    if (Date.now() - t0 > timeoutMs) return false;
    await sleep(intervalMs);
  }
}

async function main() {
  const client = new pg.Client({ connectionString: process.env.DATABASE_URL });
  await client.connect();

  // Reset the QA event to a pristine state (other events untouched).
  const qa = await client.query('SELECT event_id, total_capacity FROM events WHERE slug = $1', [QA_SLUG]);
  const qaEventId = qa.rows[0].event_id;
  const qaCap = qa.rows[0].total_capacity;
  await client.query('DELETE FROM notifications_log WHERE order_id IN (SELECT order_id FROM orders WHERE event_id = $1)', [qaEventId]);
  await client.query('DELETE FROM payments WHERE event_id = $1', [qaEventId]);
  await client.query('DELETE FROM sales_rollup WHERE event_id = $1', [qaEventId]);
  await client.query('DELETE FROM orders WHERE event_id = $1', [qaEventId]);
  await client.query('UPDATE events SET available = total_capacity WHERE event_id = $1', [qaEventId]);

  console.log(`\n=== TicketRush smoke (QA event "${QA_SLUG}", capacity ${qaCap}) ===\n`);

  // 1) health & cluster
  const health = await getJson(`${BASE}/api/health`);
  check('gateway + orders health', health.status === 200 && health.body.status === 'ok',
    `db=${health.body.db}, db_nodes=${health.body.db_nodes}`);
  check('CRDB cluster reports 3 nodes', health.body.db_nodes === 3, `db_nodes=${health.body.db_nodes}`);

  // 2) catalogue
  const events = await getJson(`${BASE}/api/events`);
  check('catalogue served', events.status === 200 && (events.body.events?.length ?? 0) >= 7,
    `${events.body.events?.length} events`);
  const qaApi = events.body.events.find((e) => e.slug === QA_SLUG);
  check('QA event fully restocked', Number(qaApi?.available) === qaCap, `available=${qaApi?.available}`);

  // 3) place an order
  const coid1 = `smoke-${Date.now()}-1`;
  const placed = await post(`${BASE}/api/orders`, {
    event_id: qaEventId, user_id: 'smoke_user', quantity: 2, client_order_id: coid1,
  });
  check('place order → 201 PENDING_PAYMENT', placed.status === 201 && placed.body.status === 'PENDING_PAYMENT',
    `order ${placed.body.order_id?.slice(0, 8)}, qty 2`);
  const orderId = placed.body.order_id;

  // 4) idempotency
  const replay = await post(`${BASE}/api/orders`, {
    event_id: qaEventId, user_id: 'smoke_user', quantity: 2, client_order_id: coid1,
  });
  check('idempotent replay → 200, same order_id', replay.status === 200 && replay.body.order_id === orderId,
    `replay flag=${replay.body.replay}`);

  // 5) payment confirmation (async, via Kafka)
  const confirmed = await waitFor(async () => {
    const r = await getJson(`${BASE}/api/orders/${orderId}`);
    return r.body.status === 'CONFIRMED';
  });
  check('payment processed → order CONFIRMED', confirmed, `order ${orderId.slice(0, 8)}`);
  const confirmedNotif = await waitFor(async () => {
    const r = await client.query(
      "SELECT count(*)::INT AS n FROM notifications_log WHERE order_id = $1 AND kind = 'ORDER_CONFIRMED'",
      [orderId]
    );
    return r.rows[0].n >= 1;
  });
  check('confirmation notification logged', confirmedNotif, 'async via Kafka');

  // 6) negative cases
  const badQty = await post(`${BASE}/api/orders`, { event_id: qaEventId, user_id: 'x', quantity: 0, client_order_id: 'smoke-bad-1' });
  check('quantity 0 → 422', badQty.status === 422, badQty.body.error);
  const noKey = await post(`${BASE}/api/orders`, { event_id: qaEventId, user_id: 'x', quantity: 1 });
  check('missing idempotency key → 422', noKey.status === 422, noKey.body.error);
  const ghost = await post(`${BASE}/api/orders`, {
    event_id: '00000000-0000-0000-0000-000000000000', user_id: 'x', quantity: 1, client_order_id: 'smoke-bad-2',
  });
  check('unknown event → 404', ghost.status === 404, ghost.body.error);
  const tooMany = await post(`${BASE}/api/orders`, {
    event_id: qaEventId, user_id: 'x', quantity: qaCap, client_order_id: 'smoke-bad-3',
  });
  check('over-capacity request → 409 sold out', tooMany.status === 409, tooMany.body.error);

  // 7) reservation expiry
  const coid2 = `smoke-${Date.now()}-2`;
  const placed2 = await post(`${BASE}/api/orders`, {
    event_id: qaEventId, user_id: 'sleepy_user', quantity: 1, client_order_id: coid2,
  });
  await client.query("UPDATE orders SET expires_at = now() - interval '1 second' WHERE order_id = $1", [placed2.body.order_id]);
  const expired = await waitFor(async () => {
    const r = await getJson(`${BASE}/api/orders/${placed2.body.order_id}`);
    return r.body.status === 'EXPIRED';
  });
  check('unpaid reservation expires (sweeper)', expired, `order ${placed2.body.order_id?.slice(0, 8)}`);
  const availAfter = await client.query('SELECT available FROM events WHERE event_id = $1', [qaEventId]);
  check('expired stock released back', Number(availAfter.rows[0].available) === qaCap - 2,
    `available=${availAfter.rows[0].available}, expected=${qaCap - 2}`);
  const expNotif = await waitFor(async () => {
    const r = await client.query(
      "SELECT count(*)::INT AS n FROM notifications_log WHERE order_id = $1 AND kind = 'RESERVATION_EXPIRED'",
      [placed2.body.order_id]
    );
    return r.rows[0].n >= 1;
  });
  check('expiry notification logged', expNotif, 'async via outbox→Kafka');

  // 8) poison message → DLQ, consumer survives
  const kafka = createKafka('smoke');
  const producer = await connectProducer(kafka);
  const admin = kafka.admin();
  await admin.connect();
  await producer.send({
    topic: 'orders.placed.v1',
    messages: [{ key: 'poison-test', value: Buffer.from('this is definitely not a protobuf message') }],
  });
  const dlqArrived = await waitFor(async () => {
    const offsets = await admin.fetchTopicOffsets('dlq.payments');
    return offsets.some((o) => Number(o.offset) > 0);
  }, { timeoutMs: 20000, intervalMs: 1000 });
  check('poison message dead-lettered (topic dlq.payments)', dlqArrived);
  const payHealth = await getJson(`${PAYMENTS}/api/health`);
  check('payments consumer survived the poison', payHealth.status === 200, `status=${payHealth.body.status}`);

  // 9) duplicate delivery → state guard, no double effect
  const metricsBefore = await getJson(`${ORDERS}/api/metrics`);
  const dup = PaymentResult.encode(PaymentResult.create({
    payment_id: '00000000-0000-0000-0000-0000000000ff',
    order_id: orderId,
    event_id: qaEventId,
    status: 'SUCCEEDED',
    processed_at_unix: Date.now(),
    quantity: 2,
    total_price: '2000.00',
  })).finish();
  await producer.send({ topic: 'payments.results.v1', messages: [{ key: orderId, value: dup }] });
  const dupHandled = await waitFor(async () => {
    const m = await getJson(`${ORDERS}/api/metrics`);
    return (m.body.payment_duplicates_skipped ?? 0) > (metricsBefore.body.payment_duplicates_skipped ?? 0);
  }, { timeoutMs: 15000, intervalMs: 500 });
  check('duplicate PaymentResult skipped by state guard', dupHandled);
  const payRows = await client.query('SELECT count(*)::INT AS n FROM payments WHERE order_id = $1', [orderId]);
  check('no duplicate payment row', payRows.rows[0].n === 1, `rows=${payRows.rows[0].n}`);

  // 10) global inventory invariant: total - available == Σ qty(PENDING_PAYMENT + CONFIRMED)
  const inv = await client.query(`
    SELECT e.slug,
           e.total_capacity - e.available AS committed,
           COALESCE(o.held, 0) AS in_live_orders,
           (e.total_capacity - e.available) = COALESCE(o.held, 0) AS ok
    FROM events e
    LEFT JOIN (
      SELECT event_id, sum(quantity) AS held
      FROM orders WHERE status IN ('PENDING_PAYMENT', 'CONFIRMED')
      GROUP BY event_id
    ) o ON o.event_id = e.event_id
    ORDER BY e.slug`);
  const badRows = inv.rows.filter((r) => !r.ok);
  check('inventory invariant across ALL events', badRows.length === 0,
    badRows.map((r) => `${r.slug}: committed=${r.committed} live=${r.in_live_orders}`).join('; ') || 'consistent everywhere');

  await producer.disconnect();
  await admin.disconnect();
  await client.end();

  console.log(`\n=== SMOKE RESULT: ${passed} passed / ${failed} failed ===`);
  process.exit(failed > 0 ? 1 : 0);
}

main().catch((err) => {
  console.error('SMOKE FATAL:', err);
  process.exit(1);
});
