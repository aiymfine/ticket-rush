// gateway — the only service exposed to the host.
// Serves the static frontend and reverse-proxies the REST APIs of the
// internal services. No business logic: a pure edge.
import express from 'express';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const PORT = Number(process.env.PORT || 8080);
const ORDERS_URL = process.env.ORDERS_URL || 'http://orders:8081';
const ANALYTICS_URL = process.env.ANALYTICS_URL || 'http://analytics:8084';
const NOTIFICATIONS_URL = process.env.NOTIFICATIONS_URL || 'http://notifications:8083';

const FRONTEND_DIR = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', '..', '..', 'frontend');
const log = console;

async function proxyTo(req, res, baseUrl) {
  const url = baseUrl + req.originalUrl;
  const init = {
    method: req.method,
    headers: { 'content-type': req.headers['content-type'] || 'application/json' },
    body: ['GET', 'HEAD'].includes(req.method) ? undefined : JSON.stringify(req.body ?? {}),
  };
  try {
    const upstream = await fetch(url, init);
    const text = await upstream.text();
    res.status(upstream.status);
    res.set('content-type', upstream.headers.get('content-type') || 'application/json');
    res.send(text);
  } catch (err) {
    log.error(`[gateway] upstream ${url} unreachable: ${err.message}`);
    res.status(502).json({ error: `upstream unavailable (${new URL(url).host})` });
  }
}

const app = express();
app.use(express.json({ limit: '64kb' }));

const ROUTES = [
  { prefix: '/api/stats', target: ANALYTICS_URL },
  { prefix: '/api/notifications', target: NOTIFICATIONS_URL },
  { prefix: '/api/orders', target: ORDERS_URL },
  { prefix: '/api/events', target: ORDERS_URL },
  { prefix: '/api/health', target: ORDERS_URL },
  { prefix: '/api/metrics', target: ORDERS_URL },
];
for (const { prefix, target } of ROUTES) {
  app.use(prefix, (req, res) => proxyTo(req, res, target));
}

app.use(express.static(FRONTEND_DIR));
app.use('/api', (req, res) => res.status(404).json({ error: `unknown API route: ${req.method} ${req.path}` }));

app.listen(PORT, '0.0.0.0', () => {
  log.info(`[gateway] frontend on :${PORT} · proxying /api → orders, analytics, notifications`);
});
