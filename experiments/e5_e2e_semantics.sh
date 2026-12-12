#!/bin/bash
# E5 — end-to-end delivery semantics: idempotency, payment saga,
# reservation expiry, poison → DLQ, duplicate delivery, inventory
# invariant. This is the full smoke suite.
set -u
cd "$(dirname "$0")/.." || exit 1
mkdir -p evidence
{
  echo "=== E5: end-to-end delivery semantics (smoke suite) ==="
  date -u
  docker compose run --rm --entrypoint node \
    -e DATABASE_URL="postgres://root@crdb-1:26257/ticket_rush?sslmode=disable" \
    -e SMOKE_BASE_URL="http://gateway:8080" \
    node-base scripts/smoke.mjs
  echo "smoke exit code: $?"
} 2>&1 | tee evidence/e5_smoke.txt
