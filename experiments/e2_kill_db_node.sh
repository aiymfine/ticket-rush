#!/bin/bash
# E2 — kill a CockroachDB node mid-load. RF3 + Raft: writes keep flowing,
# the client retry wrapper absorbs connection failures, inventory stays
# consistent. The honest cost (a few 5xx during the failover window) is
# reported, not hidden.
set -u
cd "$(dirname "$0")/.." || exit 1
mkdir -p evidence
{
  echo "=== E2: DB node failure under load ==="
  date -u
  docker compose ps --format '{{.Name}}\t{{.Status}}'

  echo
  echo "--- background load: 600 buyers / 100 concurrency (astana-winter-fest, cap 5000) ---"
  docker compose run --rm --entrypoint node node-base \
    scripts/loadtest.mjs --url http://gateway:8080 --event astana-winter-fest --buyers 600 --concurrency 100 \
    > /tmp/e2_load_output.txt 2>&1 &
  LOAD_PID=$!

  sleep 10
  echo "--- killing crdb-2 mid-load ---"
  docker compose kill crdb-2
  date -u
  echo "--- node status right after the kill ---"
  docker compose exec -T crdb-1 cockroach node status --insecure || true

  sleep 15
  echo "--- node status 15s later ---"
  docker compose exec -T crdb-1 cockroach node status --insecure || true
  docker compose ps --format '{{.Name}}\t{{.Status}}'

  wait $LOAD_PID
  echo "--- load test finished (exit $?) ---"
  cat /tmp/e2_load_output.txt

  echo
  echo "--- bringing crdb-2 back ---"
  docker compose up -d crdb-2
  sleep 25
  docker compose exec -T crdb-1 cockroach node status --insecure || true

  sleep 8
  echo "--- settle, then order status breakdown ---"
  docker compose exec -T crdb-1 cockroach sql --insecure -e \
    "SELECT status, count(*) AS n, sum(quantity) AS qty FROM ticket_rush.orders WHERE event_id = (SELECT event_id FROM ticket_rush.events WHERE slug='astana-winter-fest') GROUP BY status ORDER BY status;"

  echo
  echo "--- inventory invariant (checked THROUGH the failure; empty = held) ---"
  docker compose exec -T crdb-1 cockroach sql --insecure -e \
    "SELECT e.slug, e.total_capacity - e.available AS committed, COALESCE(sum(o.quantity) FILTER (WHERE o.status IN ('PENDING_PAYMENT','CONFIRMED')), 0) AS in_live_orders FROM ticket_rush.events e LEFT JOIN ticket_rush.orders o ON o.event_id = e.event_id GROUP BY e.slug, e.total_capacity, e.available HAVING (e.total_capacity - e.available) <> COALESCE(sum(o.quantity) FILTER (WHERE o.status IN ('PENDING_PAYMENT','CONFIRMED')), 0);"
} 2>&1 | tee evidence/e2_kill_db_node.txt
