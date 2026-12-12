// notifications — consumes payment results and expired reservations and
// writes a notification log (stands in for email/push delivery).
// Owns the notifications_log table.
import express from 'express';
import { createPool } from '../../common/db.mjs';
import { createKafka, connectProducer, runConsumer } from '../../common/kafka.mjs';
import { PaymentResult, ReservationExpired, decodeOrThrow } from '../../common/proto.mjs';
import { createMetrics } from '../../common/metrics.mjs';

const PORT = Number(process.env.PORT || 8083);

const metrics = createMetrics('notifications', [
  'notifications_sent', 'confirmations', 'failures', 'expirations',
  'duplicate_deliveries_skipped', 'poison_dlq',
]);

const log = console;
// Crash guard: an unhandled rejection in an async route would otherwise
// kill the process (Node ≥18 default) and cascade into gateway 502s.
process.on('unhandledRejection', (err) => {
  log.error(`[notifications] unhandled rejection (process kept alive): ${err && err.message}`);
});
const pool = createPool(process.env.DATABASE_URL, { log });
const kafka = createKafka('notifications');
const producer = await connectProducer(kafka);

const consumer = await runConsumer({
  kafka,
  producer,
  serviceName: 'notifications',
  groupId: 'notifications',
  topics: ['payments.results.v1', 'orders.expired.v1'],
  dlqTopic: 'dlq.notifications',
  log,
  handler: async ({ topic, message }) => {
    if (topic === 'payments.results.v1') {
      const r = decodeOrThrow(PaymentResult, message.value);
      const kind = r.status === 'SUCCEEDED' ? 'ORDER_CONFIRMED' : 'PAYMENT_FAILED';
      const text =
        r.status === 'SUCCEEDED'
          ? `Order ${r.order_id.slice(0, 8)} confirmed — ${r.quantity} ticket(s), ${r.total_price} KZT charged. See you at the show!`
          : `Payment for order ${r.order_id.slice(0, 8)} failed. The reserved tickets were released.`;
      // Idempotent write: a Kafka redelivery after a consumer restart
      // must not send the "email" twice. The guard makes each (order,
      // kind) a one-time effect; SERIALIZABLE isolation serializes racing
      // duplicates so the loser retries and then sees the winner's row.
      const ins = await pool.query(
        `INSERT INTO notifications_log (order_id, kind, message)
         SELECT $1, $2, $3 WHERE NOT EXISTS (
           SELECT 1 FROM notifications_log WHERE order_id = $1 AND kind = $2
         ) RETURNING notification_id`,
        [r.order_id, kind, text]
      );
      if (ins.rowCount === 0) {
        metrics.inc('duplicate_deliveries_skipped');
        return;
      }
      metrics.inc(r.status === 'SUCCEEDED' ? 'confirmations' : 'failures');
      metrics.inc('notifications_sent');
    } else if (topic === 'orders.expired.v1') {
      const r = decodeOrThrow(ReservationExpired, message.value);
      const text = `Reservation for order ${r.order_id.slice(0, 8)} expired — ${r.quantity} ticket(s) returned to the pool.`;
      const ins = await pool.query(
        `INSERT INTO notifications_log (order_id, kind, message)
         SELECT $1, $2, $3 WHERE NOT EXISTS (
           SELECT 1 FROM notifications_log WHERE order_id = $1 AND kind = $2
         ) RETURNING notification_id`,
        [r.order_id, 'RESERVATION_EXPIRED', text]
      );
      if (ins.rowCount === 0) {
        metrics.inc('duplicate_deliveries_skipped');
        return;
      }
      metrics.inc('expirations');
      metrics.inc('notifications_sent');
    }
  },
});

const app = express();
app.get('/api/health', async (req, res) => {
  try {
    await pool.query('SELECT 1');
    res.json({ status: 'ok', service: 'notifications' });
  } catch (err) {
    res.status(503).json({ status: 'degraded', error: err.message });
  }
});
app.get('/api/metrics', (req, res) => res.json(metrics.snapshot()));
app.get('/api/notifications/recent', async (req, res) => {
  const limit = Math.min(50, Math.max(1, Number(req.query.limit ?? 20) || 20));
  try {
    const r = await pool.query('SELECT notification_id, order_id, kind, message, created_at FROM notifications_log ORDER BY created_at DESC LIMIT $1', [limit]);
    res.json({ notifications: r.rows });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});
app.listen(PORT, '0.0.0.0', () => log.info(`[notifications] listening on :${PORT}`));

for (const sig of ['SIGTERM', 'SIGINT']) {
  process.on(sig, async () => {
    try { await consumer.disconnect(); } catch { }
    try { await producer.disconnect(); } catch { }
    try { await pool.end(); } catch { }
    process.exit(0);
  });
}
