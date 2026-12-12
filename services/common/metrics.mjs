// Tiny in-process metrics counters, exposed by every service on
// /metrics — used by the experiments to measure retries, duplicates,
// DLQ publications, etc.
export function createMetrics(service, names = []) {
  const counters = Object.fromEntries(names.map((n) => [n, 0]));
  const startedAt = Date.now();
  return {
    service,
    startedAt,
    counters,
    inc(name, by = 1) {
      counters[name] = (counters[name] || 0) + by;
    },
    snapshot() {
      return {
        service,
        uptime_seconds: Math.round((Date.now() - startedAt) / 1000),
        ...counters,
      };
    },
  };
}
