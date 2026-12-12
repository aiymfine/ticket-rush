// Shared database helpers: connection pool + transaction wrapper with
// client-side retry. CockroachDB runs every transaction with SERIALIZABLE
// isolation, so concurrent writers get 40001 "serialization failure" and
// the CLIENT is expected to retry — this is where that happens.
import pg from 'pg';

// CockroachDB's INT is 64-bit; node-pg hands int8 values back as
// strings to preserve precision. Our counters/quantities are small, so
// parse them as JS numbers — otherwise every `count(*) === 1` style
// assertion silently compares a string to a number.
pg.types.setTypeParser(20 /* int8 */, (v) => (v === null ? null : Number(v)));

const RETRYABLE_PG_CODES = new Set([
  '40001', // serialization failure (CRDB: retry the transaction)
  '08000', '08001', '08003', '08004', '08006', // connection troubles
  '57P01', // admin shutdown
  '57P03', // cannot connect now
  'ECONNREFUSED', 'ECONNRESET', 'ETIMEDOUT', 'EPIPE',
]);

export function isRetryableDbError(err) {
  if (!err) return false;
  if (RETRYABLE_PG_CODES.has(err.code)) return true;
  const msg = String(err.message || '');
  return /connection terminated|connection ended|socket hang up|server closed the connection|Connection terminated unexpectedly/i.test(msg);
}

export function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function createPool(url, { max = 8, log = console } = {}) {
  // All services connect through crdb-1 (node-pg cannot parse
  // comma-separated hosts in a URL). Failover is server-side: Raft
  // keeps serving ranges from the surviving replicas. A lost crdb-1
  // surfaces as retryable connection errors → withTxn retries →
  // consumer self-restart (kafka.mjs exit path); E2 exercises the
  // crdb-2 loss case end to end.
  const pool = new pg.Pool({
    connectionString: url,
    max,
    idleTimeoutMillis: 30_000,
    // Long acquisition timeout: under a burst, requests wait in the
    // client-side queue instead of erroring — queueing is honest,
    // erroring 500s is not.
    connectionTimeoutMillis: 15_000,
  });
  pool.on('error', (err) => log.error(`[db] idle client error: ${err.code || ''} ${err.message}`));
  return pool;
}

// Runs fn inside BEGIN/COMMIT with automatic ROLLBACK and bounded retry
// on retryable errors (40001 + connection-level failures). Every write
// path in the project goes through this wrapper.
export async function withTxn(pool, fn, { maxAttempts = 8, label = 'txn', onRetry } = {}) {
  let lastError;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const result = await fn(client, attempt);
      await client.query('COMMIT');
      return result;
    } catch (err) {
      try { await client.query('ROLLBACK'); } catch { /* connection already gone */ }
      if (isRetryableDbError(err) && attempt < maxAttempts) {
        if (onRetry) onRetry(attempt, err);
        const backoff = Math.min(500, 20 * 2 ** (attempt - 1)) + Math.random() * 30;
        await sleep(backoff);
        lastError = err;
        continue;
      }
      throw err;
    } finally {
      client.release();
    }
  }
  throw lastError;
}
