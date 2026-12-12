// payments — a deliberately stateless payment simulator (an external
// PSP stand-in). It has NO database access at all: its world is Kafka.
//
// Consumes OrderPlaced, "processes" the payment (latency + configurable
// failure rate), publishes PaymentResult. Dedup within a process
// lifetime is in-memory; across restarts redelivery can happen, which
// the orders service tolerates (guarded state transitions) — the
// at-least-once + idempotent-consumer contract in action.
import express from 'express';
import crypto from 'node:crypto';
import { createKafka, connectProducer, runConsumer } from '../../common/kafka.mjs';
import { OrderPlaced, PaymentResult, decodeOrThrow } from '../../common/proto.mjs';
import { createMetrics } from '../../common/metrics.mjs';
import { sleep } from '../../common/db.mjs';

const PORT = Number(process.env.PORT || 8082);
const SUCCESS_RATE = Number(process.env.PAYMENT_SUCCESS_RATE || 0.92);
const RESERVATION_TTL_SECONDS = Number(process.env.RESERVATION_TTL_SECONDS || 120);
const MIN_LATENCY_MS = 80;
const MAX_LATENCY_MS = 250;

const metrics = createMetrics('payments', [
  'payments_processed', 'payments_succeeded', 'payments_failed',
  'duplicates_skipped_in_memory', 'abandoned_checkouts', 'stale_payments_declined', 'poison_dlq',
]);

const log = console;
// Crash guard: an unhandled rejection in an async route would otherwise
// kill the process (Node ≥18 default) and cascade into gateway 502s.
process.on('unhandledRejection', (err) => {
  log.error(`[payments] unhandled rejection (process kept alive): ${err && err.message}`);
});
const kafka = createKafka('payments');
const producer = await connectProducer(kafka);

// At-least-once: duplicates arrive after consumer restarts. Both layers
// of defense are visible in the experiments: this map (fast, volatile)
// and the orders-service status guard (durable).
const processed = new Map();

const consumer = await runConsumer({
  kafka,
  producer,
  serviceName: 'payments',
  groupId: 'payments',
  topics: ['orders.placed.v1'],
  dlqTopic: 'dlq.payments',
  log,
  handler: async ({ message }) => {
    const order = decodeOrThrow(OrderPlaced, message.value);

    if (processed.has(order.order_id)) {
      metrics.inc('duplicates_skipped_in_memory');
      log.info(`[payments] duplicate delivery skipped in-memory: order ${order.order_id.slice(0, 8)}`);
      return;
    }

    // Abandoned-checkout simulation: users marked 'sleepy*' never
    // initiate a payment at the PSP (real-world: abandoned cart). The
    // order stays PENDING_PAYMENT until the reservations sweeper
    // expires it and releases the stock — deterministic expiry-path
    // testing without racing the happy-path payment flow.
    if (order.user_id && order.user_id.startsWith('sleepy')) {
      metrics.inc('abandoned_checkouts');
      log.info(`[payments] abandoned checkout (no payment initiated): order ${order.order_id.slice(0, 8)}`);
      return;
    }

    // Payment-page timeout: the reservation expires after
    // RESERVATION_TTL_SECONDS, and a real PSP declines a charge for an
    // expired session. Paying an already-expired reservation would
    // require a refund saga (out of scope for a simulator), so late
    // attempts are declined at the source — order state and the
    // notifications log stay consistent.
    const placedAt = Number(order.placed_at_unix) || 0;
    const ageMs = placedAt > 0 ? Date.now() - placedAt : 0;
    if (ageMs > RESERVATION_TTL_SECONDS * 1000) {
      metrics.inc('stale_payments_declined');
      log.info(`[payments] payment page expired (order ${order.order_id.slice(0, 8)}, age ${Math.round(ageMs / 1000)}s > TTL ${RESERVATION_TTL_SECONDS}s) — declined`);
      return;
    }

    // Simulate the external PSP round-trip.
    await sleep(MIN_LATENCY_MS + Math.random() * (MAX_LATENCY_MS - MIN_LATENCY_MS));
    const ok = Math.random() < SUCCESS_RATE;

    const payload = PaymentResult.encode(PaymentResult.create({
      payment_id: crypto.randomUUID(),
      order_id: order.order_id,
      event_id: order.event_id,
      status: ok ? 'SUCCEEDED' : 'FAILED',
      processed_at_unix: Date.now(),
      quantity: order.quantity,
      total_price: order.total_price,
    })).finish();

    await producer.send({
      topic: 'payments.results.v1',
      messages: [{ key: order.order_id, value: payload }],
    });
    // Mark as processed ONLY after the result is published: a crash between
    // consume and publish reprocesses the order on redelivery, and the
    // orders service dedups by guarded state transition anyway.
    processed.set(order.order_id, true);

    metrics.inc('payments_processed');
    ok ? metrics.inc('payments_succeeded') : metrics.inc('payments_failed');
    log.info(`[payments] order ${order.order_id.slice(0, 8)} → ${ok ? 'SUCCEEDED' : 'FAILED'}`);
  },
});

const app = express();
app.get('/api/health', (req, res) =>
  res.json({ status: 'ok', service: 'payments', success_rate: SUCCESS_RATE })
);
app.get('/api/metrics', (req, res) => res.json(metrics.snapshot()));
app.listen(PORT, '0.0.0.0', () => {
  log.info(`[payments] listening on :${PORT}, success rate ${SUCCESS_RATE}`);
});

for (const sig of ['SIGTERM', 'SIGINT']) {
  process.on(sig, async () => {
    try { await consumer.disconnect(); } catch { }
    try { await producer.disconnect(); } catch { }
    process.exit(0);
  });
}
