#!/bin/bash
# Diagnostic: compare each CRDB node's HLC (SELECT now()) against the
# container's system wall clock. A persistent gap means the cluster's
# HLC is ratcheted ahead of wall time (backward clock-jump artifact).
cd "$(dirname "$0")/.." || exit 1
for N in crdb-1 crdb-2 crdb-3; do
  echo "=== $N ==="
  docker compose exec -T "$N" sh -c "
    date -u '+WALL     %Y-%m-%dT%H:%M:%S.%3N'
    ./cockroach sql --insecure --host=127.0.0.1 --format csv -e 'SELECT now() AS hlc_now' 2>/dev/null | tail -1 | sed 's/^/HLC      /'
  "
done
