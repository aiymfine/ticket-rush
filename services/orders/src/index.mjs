// orders — the core service.
//
// Owns: events (inventory), orders, outbox, payments tables.
// Responsibilities:
//   1. REST API: catalogue (strong + follower reads), place order,
//      order status, recent feed, health/metrics.
//   2. The purchase transaction: SERIALIZABLE, with client-side retry
//      on 40001 — this is the anti-oversell core of the system.
//   3. Transactional outbox publisher (DB state + event commit atomically).
//   4. Reservation expiry sweeper (unpaid stock is released).
//   5. Consumer of payment results → CONFIRM / CANCEL transitions.
import express from 'express';
import crypto from 'node:crypto';
import { createPool, withTxn, sleep } from '../../common/db.mjs';
import { createKafka, connectProducer, runConsumer } from '../../common/kafka.mjs';
import { OrderPlaced, PaymentResult, ReservationExpired, decodeOrThrow } from '../../common/proto.mjs';
import { createMetrics } from '../../common/metrics.mjs';

const PORT = Number(process.env.PORT || 8081);
const TTL_SECONDS = Number(process.env.RESERVATION_TTL_SECONDS || 120);
const OUTBOX_POLL_MS = 300;
const OUTBOX_BATCH = 100;
const SWEEP_INTERVAL_MS = 3000;

const metrics = createMetrics('orders', [
  'orders_placed', 'orders_confirmed', 'orders_cancelled', 'orders_expired',
  'txn_retries', 'idempotent_replays', 'sold_out_rejections', 'not_found_rejections',
  'outbox_batches', 'outbox_events_published', 'payment_results_applied', 'payment_duplicates_skipped',
]);

const log = console;
// The orders service is the hot path: bigger pool + crash guards. The
// pool acquisition timeout is long so bursts queue client-side instead
// of erroring (they still get slow — that is the honest behavior a
// flash sale should show).
process.on('unhandledRejection', (err) => {
  log.error(`[orders] unhandled rejection (process kept alive): ${err && err.message}`);
});
const pool = createPool(process.env.DATABASE_URL, { max: 16, log });

async function connectWithRetry(fn, label, attempts = 30) {
  for (let i = 1; i <= attempts; i++) {
    try { return await fn(); } catch (err) {
      log.error(`[orders] ${label} failed (${i}/${attempts}): ${err.message}`);
      await sleep(2000);
    }
  }
  throw new Error(`${label}: retries exhausted`);
}

const kafka = createKafka('orders');
const producer = await connectWithRetry(() => connectProducer(kafka), 'producer connect');
log.info(`[orders] kafka producer connected; reservation TTL = ${TTL_SECONDS}s`);

class ApiError extends Error {
  constructor(status, message) { super(message); this.status = status; }
}

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const uuidOk = (v) => UUID_RE.test(String(v || ''));

const app = express();
app.use(express.json({ limit: '64kb' }));

// ---------------------------------------------------------------- health
app.get('/api/health', async (req, res) => {
  try {
    const db = await pool.query('SELECT 1 AS ok');
    let dbNodes = null;
    try {
      const g = await pool.query('SELECT count(*)::INT AS n FROM crdb_internal.gossip_nodes');
      dbNodes = g.rows[0].n;
    } catch { /* informational only */ }
    res.json({
      status: 'ok', service: 'orders',
      db: db.rows[0].ok === 1 ? 'up' : '?',
      db_nodes: dbNodes,
      reservation_ttl_seconds: TTL_SECONDS,
    });
  } catch (err) {
    res.status(503).json({ status: 'degraded', service: 'orders', error: err.message });
  }
});

app.get('/api/metrics', (req, res) => res.json(metrics.snapshot()));

// ---------------------------------------------------------------- catalogue
// ?stale=1 switches to a bounded-staleness follower read — any replica
// can serve it (see experiments/e4_follower_reads.sh).
app.get('/api/events', async (req, res) => {
  // Three read modes for the replication demo:
  //   (default)  strong — leaseholder read, always current
  //   ?stale=1   follower — any replica, bounded staleness
  //   ?lag=N     historical — AS OF SYSTEM TIME N seconds ago (MVCC time travel)
  const stale = req.query.stale === '1';
  const lag = req.query.lag ? Math.min(30, Math.max(1, Number(req.query.lag) || 5)) : null;
  const cols = 'event_id, slug, name, kind, venue, starts_at, price, total_capacity, available';
  let sql;
  let mode;
  if (stale) {
    sql = `SELECT ${cols} FROM events AS OF SYSTEM TIME follower_read_timestamp() ORDER BY starts_at`;
    mode = 'follower (bounded staleness)';
  } else if (lag) {
    sql = `SELECT ${cols} FROM events AS OF SYSTEM TIME '-${lag} seconds' ORDER BY starts_at`;
    mode = `historical (AS OF SYSTEM TIME -${lag}s)`;
  } else {
    sql = `SELECT ${cols} FROM events ORDER BY starts_at`;
    mode = 'strong (leaseholder)';
  }
  try {
    const r = await pool.query(sql);
    res.json({
      read_mode: mode,
      events: r.rows.map((row) => ({ ...row, sold: row.total_capacity - row.available })),
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ---------------------------------------------------------------- place order
app.post('/api/orders', async (req, res) => {
  const { event_id, user_id, quantity, client_order_id } = req.body || {};
  if (!uuidOk(event_id)) return res.status(422).json({ error: 'event_id must be a UUID' });
  if (typeof user_id !== 'string' || user_id.length < 1 || user_id.length > 64)
    return res.status(422).json({ error: 'user_id must be a string of 1-64 chars' });
  const qty = Number(quantity ?? 1);
  if (!Number.isInteger(qty) || qty < 1 || qty > 10)
    return res.status(422).json({ error: 'quantity must be an integer between 1 and 10' });
  if (typeof client_order_id !== 'string' || client_order_id.length < 1 || client_order_id.length > 120)
    return res.status(422).json({ error: 'client_order_id is required (idempotency key)' });

  // Fast idempotency path: same key → same order, no transaction at all.
  // (Guarded: under a 200-concurrent burst the pool can momentarily time
  // out on acquisition — an unhandled rejection in an async route would
  // kill the whole process (Node ≥18 default), which under load becomes a
  // crash loop and turns every in-flight request into a gateway 502.)
  let existing;
  try {
    existing = await pool.query(
      'SELECT order_id, status, total_price FROM orders WHERE client_order_id = $1',
      [client_order_id]
    );
  } catch (err) {
    log.error(`[orders] idempotency lookup failed: ${err.message}`);
    return res.status(500).json({ error: 'internal error' });
  }
  if (existing.rowCount > 0) {
    metrics.inc('idempotent_replays');
    return res.status(200).json({ ...existing.rows[0], replay: true });
  }

  try {
    const order = await withTxn(pool, async (client) => {
      // Lock the inventory row. Under SERIALIZABLE isolation a losing
      // writer gets 40001 and the wrapper retries — overselling is
      // impossible by construction.
      const ev = await client.query(
        'SELECT available, price FROM events WHERE event_id = $1 FOR UPDATE',
        [event_id]
      );
      if (ev.rowCount === 0) throw new ApiError(404, 'event not found');
      const { available, price } = ev.rows[0];
      if (Number(available) < qty) throw new ApiError(409, 'sold out');

      const order_id = crypto.randomUUID();
      const total_price = (Number(price) * qty).toFixed(2);
      const expires_at = new Date(Date.now() + TTL_SECONDS * 1000).toISOString();

      await client.query('UPDATE events SET available = available - $2 WHERE event_id = $1', [event_id, qty]);
      await client.query(
        `INSERT INTO orders (event_id, order_id, user_id, quantity, total_price, status, client_order_id, expires_at)
         VALUES ($1, $2, $3, $4, $5, 'PENDING_PAYMENT', $6, $7)`,
        [event_id, order_id, user_id, qty, total_price, client_order_id, expires_at]
      );
      // The event is committed in the SAME transaction as the order —
      // the transactional outbox pattern. No dual-write anomaly.
      const payload = OrderPlaced.encode(OrderPlaced.create({
        order_id, event_id, user_id,
        quantity: qty, total_price, client_order_id,
        placed_at_unix: Date.now(),
      })).finish();
      await client.query(
        'INSERT INTO outbox (topic, key, payload) VALUES ($1, $2, $3)',
        ['orders.placed.v1', order_id, payload]
      );
      return { order_id, total_price, expires_at };
    }, { onRetry: () => metrics.inc('txn_retries') });

    metrics.inc('orders_placed');
    return res.status(201).json({ ...order, status: 'PENDING_PAYMENT', ttl_seconds: TTL_SECONDS });
  } catch (err) {
    // Two concurrent requests with the same idempotency key: the unique
    // index decides, the loser becomes a replay.
    if (err.code === '23505' && /client_order_id/i.test(`${err.constraint ?? ''} ${err.message ?? ''}`)) {
      try {
        const ex = await pool.query(
          'SELECT order_id, status, total_price FROM orders WHERE client_order_id = $1',
          [client_order_id]
        );
        if (ex.rowCount > 0) {
          metrics.inc('idempotent_replays');
          return res.status(200).json({ ...ex.rows[0], replay: true });
        }
      } catch (lookupErr) {
        // The replay lookup itself failed (DB trouble): answer, don't hang.
        log.error(`[orders] idempotent replay lookup failed: ${lookupErr.message}`);
        return res.status(500).json({ error: 'internal error' });
      }
    }
    if (err instanceof ApiError) {
      if (err.status === 409) metrics.inc('sold_out_rejections');
      if (err.status === 404) metrics.inc('not_found_rejections');
      return res.status(err.status).json({ error: err.message });
    }
    log.error(`[orders] place failed: ${err.message}`);
    return res.status(500).json({ error: 'internal error' });
  }
});

// ---------------------------------------------------------------- live feed
// NOTE: registered BEFORE /api/orders/:id on purpose — Express matches
// in registration order, and ':id' would otherwise swallow the literal
// 'recent' and fail the UUID guard with 422.
app.get('/api/orders/recent', async (req, res) => {
  const limit = Math.min(50, Math.max(1, Number(req.query.limit ?? 20) || 20));
  try {
    const r = await pool.query(
      `SELECT o.order_id, o.user_id, o.quantity, o.total_price, o.status, o.placed_at,
              e.name AS event_name, e.slug AS event_slug
       FROM orders o JOIN events e ON e.event_id = o.event_id
       ORDER BY o.placed_at DESC
       LIMIT $1`,
      [limit]
    );
    res.json({ orders: r.rows });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ---------------------------------------------------------------- order status
app.get('/api/orders/:id', async (req, res) => {
  if (!uuidOk(req.params.id)) return res.status(422).json({ error: 'order_id must be a UUID' });
  try {
    const r = await pool.query(
      `SELECT o.order_id, o.user_id, o.quantity, o.total_price, o.status, o.placed_at, o.expires_at, o.paid_at,
              e.name AS event_name, e.slug AS event_slug
       FROM orders o JOIN events e ON e.event_id = o.event_id
       WHERE o.order_id = $1`,
      [req.params.id]
    );
    if (r.rowCount === 0) return res.status(404).json({ error: 'order not found' });
    res.json(r.rows[0]);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.use((req, res) => res.status(404).json({ error: `no route: ${req.method} ${req.path}` }));

// ================================================================ outbox publisher
let useSkipLocked = true;
let publishing = false;

async function publishOutboxOnce() {
  if (publishing) return;
  publishing = true;
  try {
    await withTxn(pool, async (client) => {
      const claim = useSkipLocked
        ? `SELECT id, topic, key, payload FROM outbox
           WHERE published_at IS NULL
           ORDER BY created_at
           LIMIT ${OUTBOX_BATCH}
           FOR UPDATE SKIP LOCKED`
        : `SELECT id, topic, key, payload FROM outbox
           WHERE published_at IS NULL
           ORDER BY created_at
           LIMIT ${OUTBOX_BATCH}
           FOR UPDATE`;
      let rows;
      try {
        rows = (await client.query(claim)).rows;
      } catch (err) {
        if (/SKIP LOCKED/i.test(err.message ?? '')) {
          useSkipLocked = false; // older CRDB: single publisher, plain lock is fine
          rows = (await client.query(claim.replace(' SKIP LOCKED', ''))).rows;
        } else {
          throw err;
        }
      }
      if (!rows || rows.length === 0) return;

      const byTopic = new Map();
      for (const r of rows) {
        if (!byTopic.has(r.topic)) byTopic.set(r.topic, []);
        byTopic.get(r.topic).push({ key: r.key, value: Buffer.from(r.payload) });
      }
      for (const [topic, messages] of byTopic) {
        // Crash after send but before the UPDATE below → the event is
        // published twice. Consumers are idempotent; this is at-least-once.
        await producer.send({ topic, messages });
      }
      await client.query(
        'UPDATE outbox SET published_at = now() WHERE id = ANY($1::uuid[])',
        [rows.map((r) => r.id)]
      );
      metrics.inc('outbox_events_published', rows.length);
      metrics.inc('outbox_batches');
    }, { onRetry: () => metrics.inc('txn_retries') });
  } catch (err) {
    log.error(`[orders] outbox publish failed: ${err.message}`);
  } finally {
    publishing = false;
  }
}
setInterval(publishOutboxOnce, OUTBOX_POLL_MS);

// ================================================================ expiry sweeper
let sweeping = false;

async function sweepOnce() {
  if (sweeping) return;
  sweeping = true;
  try {
    const due = await pool.query(
      `SELECT event_id, order_id FROM orders
       WHERE status = 'PENDING_PAYMENT' AND expires_at < now()
       LIMIT 50`
    );
    for (const o of due.rows) {
      await withTxn(pool, async (client) => {
        const upd = await client.query(
          `UPDATE orders SET status = 'EXPIRED'
           WHERE event_id = $1 AND order_id = $2 AND status = 'PENDING_PAYMENT'
           RETURNING quantity`,
          [o.event_id, o.order_id]
        );
        if (upd.rowCount === 0) return; // already confirmed/cancelled by a racing payment
        const qty = upd.rows[0].quantity;
        await client.query('UPDATE events SET available = available + $2 WHERE event_id = $1', [o.event_id, qty]);
        const payload = ReservationExpired.encode(ReservationExpired.create({
          order_id: String(o.order_id), event_id: String(o.event_id),
          quantity: qty, expired_at_unix: Date.now(),
        })).finish();
        await client.query(
          'INSERT INTO outbox (topic, key, payload) VALUES ($1, $2, $3)',
          ['orders.expired.v1', String(o.order_id), payload]
        );
        metrics.inc('orders_expired');
      }, { onRetry: () => metrics.inc('txn_retries') });
    }
  } catch (err) {
    log.error(`[orders] sweep failed: ${err.message}`);
  } finally {
    sweeping = false;
  }
}
setInterval(sweepOnce, SWEEP_INTERVAL_MS);

// ================================================================ payment results consumer
const consumer = await runConsumer({
  kafka,
  producer,
  serviceName: 'orders',
  groupId: 'orders-results',
  topics: ['payments.results.v1'],
  dlqTopic: 'dlq.orders-results',
  log,
  handler: async ({ message }) => {
    const result = decodeOrThrow(PaymentResult, message.value);
    if (result.status === 'SUCCEEDED') {
      const outcome = await withTxn(pool, async (client) => {
        const upd = await client.query(
          `UPDATE orders SET status = 'CONFIRMED', paid_at = now()
           WHERE order_id = $1 AND status = 'PENDING_PAYMENT'
           RETURNING event_id`,
          [String(result.order_id)]
        );
        if (upd.rowCount === 0) return 'skipped';
        await client.query(
          `INSERT INTO payments (order_id, event_id, status) VALUES ($1, $2, 'SUCCEEDED')
           ON CONFLICT (order_id) DO NOTHING`,
          [String(result.order_id), String(result.event_id)]
        );
        return 'applied';
      }, { onRetry: () => metrics.inc('txn_retries') });
      // Metrics live OUTSIDE the txn callback: a 40001 retry re-runs the
      // body, so counting inside would over-count (audit L6).
      if (outcome === 'skipped') metrics.inc('payment_duplicates_skipped');
      else { metrics.inc('payment_results_applied'); metrics.inc('orders_confirmed'); }
    } else if (result.status === 'FAILED') {
      const outcome = await withTxn(pool, async (client) => {
        const upd = await client.query(
          `UPDATE orders SET status = 'CANCELLED'
           WHERE order_id = $1 AND status = 'PENDING_PAYMENT'
           RETURNING event_id, quantity`,
          [String(result.order_id)]
        );
        if (upd.rowCount === 0) return 'skipped';
        const { event_id, quantity } = upd.rows[0];
        await client.query('UPDATE events SET available = available + $2 WHERE event_id = $1', [event_id, quantity]);
        await client.query(
          `INSERT INTO payments (order_id, event_id, status) VALUES ($1, $2, 'FAILED')
           ON CONFLICT (order_id) DO NOTHING`,
          [String(result.order_id), String(result.event_id)]
        );
        return 'applied';
      }, { onRetry: () => metrics.inc('txn_retries') });
      if (outcome === 'skipped') metrics.inc('payment_duplicates_skipped');
      else { metrics.inc('payment_results_applied'); metrics.inc('orders_cancelled'); }
    }
  },
});

// ================================================================ serve
app.listen(PORT, '0.0.0.0', () => {
  log.info(`[orders] listening on :${PORT} (TTL=${TTL_SECONDS}s)`);
});

for (const sig of ['SIGTERM', 'SIGINT']) {
  process.on(sig, async () => {
    log.info(`[orders] ${sig} received, shutting down…`);
    try { await consumer.disconnect(); } catch { }
    try { await producer.disconnect(); } catch { }
    try { await pool.end(); } catch { }
    process.exit(0);
  });
}
