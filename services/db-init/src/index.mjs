// db-init: one-shot service. Applies the schema, seeds demo events,
// splits the orders index into per-event ranges, creates Kafka topics.
// Exits 0 so compose can gate the other services on completion.
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import pg from 'pg';
import { createKafka } from '../../common/kafka.mjs';

const ROOT = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', '..', '..');

const SEED = `
INSERT INTO events (slug, name, kind, venue, starts_at, price, total_capacity, available) VALUES
  ('q-pop-united',      'Q-Pop United Live',       'CONCERT',  'Almaty Arena, Almaty',   '2027-01-15 19:00+05', 18000.00, 500,  500),
  ('astana-winter-fest','Astana Winter Fest',       'FESTIVAL', 'EXPO Grounds, Astana',   '2027-02-05 12:00+05', 25000.00, 5000, 5000),
  ('flash-neon',        'Neon Nights Flash Sale',   'CONCERT',  'Halyk Arena, Astana',    '2027-01-22 20:00+05', 12000.00, 100,  100),
  ('indie-wave',        'Indie Wave Almaty',        'FESTIVAL', 'Central Park, Almaty',   '2027-06-18 14:00+05', 15000.00, 2000, 2000),
  ('astana-opera-gala', 'Opera Gala Evening',       'CONCERT',  'Astana Opera',           '2027-03-01 18:30+05', 45000.00, 500,  500),
  ('dq-steppe',         'Dala Qoshyntary Fest',     'FESTIVAL', 'Koktobe Open Air',       '2027-07-10 15:00+05', 8000.00,  3000, 3000),
  ('qa-rehearsal',      'Tech Rehearsal (QA)',      'CONCERT',  'Backstage',              '2027-01-10 10:00+05', 1000.00,  5,    5)
ON CONFLICT (slug) DO NOTHING;
`;

const TOPICS = [
  'orders.placed.v1',
  'payments.results.v1',
  'orders.expired.v1',
  'dlq.payments',
  'dlq.orders-results',
  'dlq.notifications',
  'dlq.analytics',
];

function firstSqlLine(stmt) {
  for (const line of stmt.split('\n')) {
    const t = line.trim();
    if (t && !t.startsWith('--')) return t.slice(0, 90);
  }
  return stmt.slice(0, 90);
}

// WSL2 labs: periodic host-time sync can step the VM clock backwards,
// which makes CRDB's monotonic HLC look ~1s "in the future" for a while.
// Schema statements are idempotent (IF NOT EXISTS), so retrying is safe.
async function withRetry(fn, label, attempts = 6, waitMs = 2000) {
  for (let i = 1; ; i++) {
    try {
      return await fn();
    } catch (err) {
      const retryable = err && (
        err.code === 'XXUUU' ||
        err.code === '40001' ||
        /too far|future|clock|connection|restart|unavailable/i.test(String(err.message ?? ''))
      );
      if (i >= attempts || !retryable) throw err;
      console.warn(`[db-init]   retry ${i}/${attempts - 1} (${label}): ${err.message?.slice(0, 120)}`);
      await new Promise((r) => setTimeout(r, waitMs));
    }
  }
}

async function main() {
  console.log('[db-init] connecting to CockroachDB (crdb-1, defaultdb)…');
  const client = new pg.Client({ connectionString: process.env.DATABASE_URL });
  await client.connect();

  // 1) Schema — statement by statement. Comments are stripped BEFORE
  //    splitting (a ';' inside a comment would otherwise corrupt the
  //    split). Core statements are fatal; the experimental ones (hash
  //    index, splits) only warn so the stack still boots.
  console.log('[db-init] applying schema…');
  const schemaSql = await readFile(path.join(ROOT, 'db', 'init.sql'), 'utf8');
  const noComments = schemaSql
    .split('\n')
    .filter((line) => !line.trim().startsWith('--'))
    .join('\n');
  const statements = noComments
    .split(';')
    .map((s) => s.trim())
    .filter(Boolean);
  const TOLERANT = /USING HASH|SPLIT AT/;
  for (const stmt of statements) {
    try {
      await withRetry(() => client.query(stmt), firstSqlLine(stmt));
      console.log(`[db-init]   ok: ${firstSqlLine(stmt)}`);
    } catch (err) {
      if (TOLERANT.test(stmt)) {
        console.warn(`[db-init]   optional (skipped): ${firstSqlLine(stmt)} — ${err.message}`);
        continue;
      }
      throw err;
    }
  }

  // 2) Seed demo events (idempotent).
  console.log('[db-init] seeding events…');
  await withRetry(() => client.query(SEED), 'seed');
  const count = await client.query('SELECT count(*)::INT AS n FROM events');
  console.log(`[db-init]   events in catalogue: ${count.rows[0].n}`);

  // 3) Explicit range splits (one range per event in the orders PK).
  console.log('[db-init] applying range splits…');
  try {
    const splitsSql = await readFile(path.join(ROOT, 'db', 'splits.sql'), 'utf8');
    await client.query(splitsSql);
    console.log('[db-init]   splits applied');
  } catch (err) {
    console.warn(`[db-init]   splits skipped: ${err.message}`);
  }

  await client.end();

  // 4) Kafka topics: 3 partitions each, ordered by key (order_id).
  console.log('[db-init] creating Kafka topics…');
  const kafka = createKafka('db-init');
  const admin = kafka.admin();
  await admin.connect();
  for (const topic of TOPICS) {
    try {
      await admin.createTopics({ topics: [{ topic, numPartitions: 3, replicationFactor: 1 }] });
      console.log(`[db-init]   created: ${topic} (3 partitions)`);
    } catch (err) {
      if (/already exists|TOPIC_ALREADY_EXISTS/i.test(err.message ?? '')) {
        console.log(`[db-init]   exists:  ${topic}`);
        continue;
      }
      throw err;
    }
  }
  await admin.disconnect();

  console.log('[db-init] done ✔');
  process.exit(0);
}

main().catch((err) => {
  console.error('[db-init] FATAL', err);
  process.exit(1);
});
