#!/bin/bash
# E8 — kill the payments consumer mid-load, restart it: redelivery must
# leave zero stuck orders and zero double effects (at-least-once +
# idempotency, proven live).
set -u
cd "$(dirname "$0")/.." || exit 1
mkdir -p evidence
{
  echo "=== E8: payments crash → redelivery → idempotent processing ==="
  date -u

  echo "--- background load: 300 buyers / 50 concurrency (indie-wave, cap 2000) ---"
  docker compose run --rm --entrypoint node node-base \
    scripts/loadtest.mjs --url http://gateway:8080 --event indie-wave --buyers 300 --concurrency 50 \
    > /tmp/e8_load_output.txt 2>&1 &
  LOAD_PID=$!

  sleep 6
  echo "--- killing payments mid-processing ---"
  docker compose kill payments
  date -u
  sleep 3
  echo "--- restarting payments (fresh in-memory dedup map) ---"
  docker compose up -d payments

  wait $LOAD_PID
  echo "--- load finished (exit $?) ---"
  cat /tmp/e8_load_output.txt

  echo "--- settling 30s (payments lag + TTL headroom) ---"
  sleep 30

  echo "--- stuck orders (PENDING_PAYMENT older than 6 min) — expect 0 ---"
  docker compose exec -T crdb-1 cockroach sql --insecure -e \
    "SELECT count(*) AS stuck FROM ticket_rush.orders WHERE status = 'PENDING_PAYMENT' AND placed_at < now() - interval '6 minutes';"

  echo "--- payments metrics: duplicates skipped in-memory after restart ---"
  docker compose exec -T gateway wget -qO- http://payments:8082/api/metrics || true

  echo
  echo "--- orders metrics: duplicate payment results skipped by the state guard ---"
  docker compose exec -T gateway wget -qO- http://orders:8081/api/metrics || true

  echo
  echo "--- notifications metrics: duplicate deliveries skipped by the dedup insert ---"
  docker compose exec -T gateway wget -qO- http://notifications:8083/api/metrics || true

  echo
  echo "--- order status breakdown for the event ---"
  docker compose exec -T crdb-1 cockroach sql --insecure -e \
    "SELECT status, count(*) AS n FROM ticket_rush.orders WHERE event_id = (SELECT event_id FROM ticket_rush.events WHERE slug='indie-wave') GROUP BY status ORDER BY status;"

  echo "--- confirmed orders vs confirmation notifications (must match) ---"
  docker compose exec -T crdb-1 cockroach sql --insecure -e \
    "SELECT (SELECT count(*) FROM ticket_rush.orders WHERE status='CONFIRMED') AS confirmed_orders, (SELECT count(*) FROM ticket_rush.notifications_log WHERE kind='ORDER_CONFIRMED') AS confirmation_notifications;"
} 2>&1 | tee evidence/e8_payments_crash.txt
