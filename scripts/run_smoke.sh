#!/bin/bash
# Run the E2E smoke test inside the compose network.
cd /mnt/c/Users/aiymka/ticket-rush || exit 1
docker compose run --rm --entrypoint node \
  -e DATABASE_URL="postgres://root@crdb-1:26257/ticket_rush?sslmode=disable" \
  -e SMOKE_BASE_URL="http://gateway:8080" \
  -e ORDERS_DIRECT="http://orders:8081" \
  -e PAYMENTS_DIRECT="http://payments:8082" \
  node-base scripts/smoke.mjs
echo "SMOKE_EXIT=$?"
