// analytics — consumes order/payment events and maintains per-event,
// per-minute rollups (event-carried state: no joins against the orders
// table). Serves /api/stats for the live dashboard.
//
// A separate consumer group from payments/notifications: every topic
// fan-out is an independent, independently-scaled reader.
import express from 'express';
import { createPool, withTxn } from '../../common/db.mjs';
import { createKafka, connectProducer, runConsumer } from '../../common/kafka.mjs';
import { OrderPlaced, PaymentResult, decodeOrThrow } from '../../common/proto.mjs';
import { createMetrics } from '../../common/metrics.mjs';

const PORT = Number(process.env.PORT || 8084);

const metrics = createMetrics('analytics', [
  'order_events_consumed', 'payment_events_consumed', 'rollups_upserted',
  'duplicates_skipped', 'txn_retries', 'poison_dlq',
]);

const log = console;
// Crash guard: an unhandled rejection in an async route would otherwise
// kill the process (Node ≥18 default) and cascade into gateway 502s.
process.on('unhandledRejection', (err) => {
  log.error(`[analytics] unhandled rejection (process kept alive): ${err && err.message}`);
});
const pool = createPool(process.env.DATABASE_URL, { log });
const kafka = createKafka('analytics');
const producer = await connectProducer(kafka);

function minuteBucket(unixMs) {
  // ProtobufJS decodes 64-bit integer fields as Long objects, not JS
  // numbers — `new Date(Long)` is an Invalid Date and toISOString()
  // throws "Invalid time value" (which would silently skip EVERY
  // message). Coerce explicitly; a malformed/missing timestamp falls
  // back to the arrival time so the event still lands in a bucket.
  const ms = Number(unixMs);
  const d = Number.isFinite(ms) && ms > 0 ? new Date(ms) : new Date();
  d.setSeconds(0, 0);
  return d.toISOString();
}

const consumer = await runConsumer({
  kafka,
  producer,
  serviceName: 'analytics',
  groupId: 'analytics',
  topics: ['orders.placed.v1', 'payments.results.v1'],
  dlqTopic: 'dlq.analytics',
  log,
  handler: async ({ topic, message }) => {
    if (topic === 'orders.placed.v1') {
      const e = decodeOrThrow(OrderPlaced, message.value);
      // Idempotency gate: the dedup row and the rollup upsert commit in
      // ONE transaction, so a redelivered message inserts nothing and
      // counts nothing (same pattern as the notifications consumer).
      const applied = await withTxn(pool, async (client) => {
        const gate = await client.query(
          'INSERT INTO analytics_dedup (order_id, kind) VALUES ($1, $2) ON CONFLICT DO NOTHING RETURNING order_id',
          [String(e.order_id), 'placed']
        );
        if (gate.rowCount === 0) return false;
        await client.query(
          `INSERT INTO sales_rollup (event_id, bucket_ts, orders_placed)
           VALUES ($1, $2, 1)
           ON CONFLICT (event_id, bucket_ts) DO UPDATE
           SET orders_placed = sales_rollup.orders_placed + excluded.orders_placed,
               updated_at = now()`,
          [e.event_id, minuteBucket(e.placed_at_unix)]
        );
        return true;
      }, { onRetry: () => metrics.inc('txn_retries') });
      if (applied) { metrics.inc('order_events_consumed'); metrics.inc('rollups_upserted'); }
      else metrics.inc('duplicates_skipped');
    } else if (topic === 'payments.results.v1') {
      const r = decodeOrThrow(PaymentResult, message.value);
      if (r.status !== 'SUCCEEDED') return; // failures/expiries never count as revenue
      const applied = await withTxn(pool, async (client) => {
        const gate = await client.query(
          'INSERT INTO analytics_dedup (order_id, kind) VALUES ($1, $2) ON CONFLICT DO NOTHING RETURNING order_id',
          [String(r.order_id), 'payment_result']
        );
        if (gate.rowCount === 0) return false;
        await client.query(
          `INSERT INTO sales_rollup (event_id, bucket_ts, tickets_sold, revenue)
           VALUES ($1, $2, $3, $4)
           ON CONFLICT (event_id, bucket_ts) DO UPDATE
           SET tickets_sold = sales_rollup.tickets_sold + excluded.tickets_sold,
               revenue = sales_rollup.revenue + excluded.revenue,
               updated_at = now()`,
          [r.event_id, minuteBucket(r.processed_at_unix), r.quantity, r.total_price]
        );
        return true;
      }, { onRetry: () => metrics.inc('txn_retries') });
      if (applied) { metrics.inc('payment_events_consumed'); metrics.inc('rollups_upserted'); }
      else metrics.inc('duplicates_skipped');
    }
  },
});

const app = express();

app.get('/api/health', async (req, res) => {
  try {
    await pool.query('SELECT 1');
    res.json({ status: 'ok', service: 'analytics' });
  } catch (err) {
    res.status(503).json({ status: 'degraded', error: err.message });
  }
});
app.get('/api/metrics', (req, res) => res.json(metrics.snapshot()));

app.get('/api/stats', async (req, res) => {
  try {
    const [totals, topEvents, perMinute, pending] = await Promise.all([
      pool.query(
        `SELECT COALESCE(sum(orders_placed), 0)::INT AS orders,
                COALESCE(sum(tickets_sold), 0)::INT AS tickets,
                COALESCE(sum(revenue), 0)::STRING AS revenue
         FROM sales_rollup`
      ),
      pool.query(
        `SELECT e.name, e.slug, COALESCE(sum(r.tickets_sold), 0)::INT AS tickets,
                COALESCE(sum(r.revenue), 0)::STRING AS revenue
         FROM sales_rollup r JOIN events e ON e.event_id = r.event_id
         GROUP BY e.name, e.slug
         ORDER BY sum(r.revenue) DESC NULLS LAST
         LIMIT 10`
      ),
      pool.query(
        `SELECT bucket_ts, COALESCE(sum(tickets_sold), 0)::INT AS tickets
         FROM sales_rollup GROUP BY bucket_ts ORDER BY bucket_ts DESC LIMIT 30`
      ),
      pool.query(`SELECT count(*)::INT AS n FROM orders WHERE status = 'PENDING_PAYMENT'`),
    ]);
    res.json({
      totals: totals.rows[0],
      top_events: topEvents.rows,
      per_minute: perMinute.rows.reverse(),
      pending_payments: pending.rows[0].n,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.use((req, res) => res.status(404).json({ error: `no route: ${req.method} ${req.path}` }));

app.listen(PORT, '0.0.0.0', () => log.info(`[analytics] listening on :${PORT}`));

for (const sig of ['SIGTERM', 'SIGINT']) {
  process.on(sig, async () => {
    try { await consumer.disconnect(); } catch { }
    try { await producer.disconnect(); } catch { }
    try { await pool.end(); } catch { }
    process.exit(0);
  });
}
