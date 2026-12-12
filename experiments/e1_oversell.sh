#!/bin/bash
# E1 — THE oversell test: 1000 concurrent buyers race for 100 tickets.
# Expected: exactly 100 sold, 0 oversold, everyone else gets a clean 409.
set -u
cd "$(dirname "$0")/.." || exit 1
mkdir -p evidence
{
  echo "=== E1: oversell under contention (flash sale) ==="
  date -u
  echo
  docker compose run --rm --entrypoint node node-base \
    scripts/loadtest.mjs --url http://gateway:8080 --event flash-neon --buyers 1000 --concurrency 200
  LOAD_EXIT=$?
  echo
  echo "--- settle: waiting for payments to confirm ---"
  sleep 12
  echo "--- inventory snapshot (CockroachDB) ---"
  docker compose exec -T crdb-1 cockroach sql --insecure -e \
    "SELECT slug, total_capacity, available, total_capacity - available AS sold FROM ticket_rush.events WHERE slug = 'flash-neon';"
  echo "--- order status breakdown ---"
  docker compose exec -T crdb-1 cockroach sql --insecure -e \
    "SELECT status, count(*) AS n, sum(quantity) AS qty FROM ticket_rush.orders WHERE event_id = (SELECT event_id FROM ticket_rush.events WHERE slug='flash-neon') GROUP BY status ORDER BY status;"
  echo
  echo "loadtest exit code: $LOAD_EXIT (0 = oversell invariant held)"
} 2>&1 | tee evidence/e1_oversell.txt
