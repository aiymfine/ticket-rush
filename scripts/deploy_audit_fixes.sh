#!/bin/bash
# Deploy the audit-fix package (C1 route order, C2 analytics idempotency,
# C3 guards, L6 metrics, S4 loopback binds) and verify live.
cd /mnt/c/Users/aiymka/ticket-rush || exit 1

echo '=== [1] rebuild image with the fixes ==='
docker compose build node-base 2>&1 | tail -2

echo '=== [2] recreate all services ==='
docker compose up -d 2>&1 | tail -4

echo '=== [3] wait for services to bind (25s) ==='
sleep 25

echo '=== [4] verify C1 fix: GET /api/orders/recent (was 422) ==='
docker compose exec -T gateway wget -qO- http://orders:8081/api/orders/recent 2>&1 | head -c 400
echo

echo '=== [5] smoke suite ==='
docker compose run --rm --entrypoint node node-base scripts/smoke.mjs 2>&1 | tail -32

echo '=== [6] analytics metrics after smoke (duplicates_skipped expected) ==='
docker compose exec -T gateway wget -qO- http://analytics:8084/api/metrics || true
echo

echo '=== [7] analytics_dedup table created ==='
docker compose exec -T crdb-1 cockroach sql --insecure -d ticket_rush -e "SELECT count(*) AS dedup_rows FROM analytics_dedup;"
echo '=== FIX DEPLOY DONE ==='
