#!/bin/bash
# E7 — load profile: same 300-buyer run at concurrency 1 / 5 / 10 / 50.
# Shows how contention (serializable retries on the hot inventory row)
# shapes latency, and where the throughput ceiling sits.
set -u
cd "$(dirname "$0")/.." || exit 1
mkdir -p evidence
{
  echo "=== E7: load levels 1 / 5 / 10 / 50 (300 buyers each, dq-steppe) ==="
  date -u
  for C in 1 5 10 50; do
    echo
    echo ">>> concurrency = $C"
    docker compose run --rm --entrypoint node node-base \
      scripts/loadtest.mjs --url http://gateway:8080 --event dq-steppe --buyers 300 --concurrency "$C"
    sleep 8
  done
  echo
  echo "--- final inventory for the event ---"
  docker compose exec -T crdb-1 cockroach sql --insecure -e \
    "SELECT slug, total_capacity, available, total_capacity - available AS sold FROM ticket_rush.events WHERE slug='dq-steppe';"
} 2>&1 | tee evidence/e7_load_levels.txt
