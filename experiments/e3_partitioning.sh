#!/bin/bash
# E3 — partitioning & replication topology evidence:
# range splits, lease holders, the hash-sharded index, zone config.
set -u
cd "$(dirname "$0")/.." || exit 1
mkdir -p evidence
{
  echo "=== E3: partitioning & replication topology ==="
  date -u

  echo
  echo "--- replication zone for the database (num_replicas = 3) ---"
  docker compose exec -T crdb-1 cockroach sql --insecure -e \
    "SHOW ZONE CONFIGURATION FOR DATABASE ticket_rush;"

  echo
  echo "--- ranges of the ORDERS primary index, with lease holders (one range per event) ---"
  docker compose exec -T crdb-1 cockroach sql --insecure -e \
    "SHOW RANGES FROM TABLE ticket_rush.orders WITH DETAILS;"

  echo
  echo "--- ranges of the hash-sharded index on order_id (16 buckets) ---"
  docker compose exec -T crdb-1 cockroach sql --insecure -e \
    "SHOW RANGES FROM INDEX ticket_rush.orders@idx_orders_order_id_hash WITH DETAILS;"

  echo
  echo "--- SHOW RANGE FOR ROW: which node serves a concrete order row ---"
  ROW=$(docker compose exec -T crdb-1 cockroach sql --insecure --format csv -e \
    "SELECT event_id, order_id FROM ticket_rush.orders LIMIT 1;" | tail -1)
  echo "row (event_id, order_id): $ROW"
  EVENT_ID=$(echo "$ROW" | cut -d, -f1)
  ORDER_ID=$(echo "$ROW" | cut -d, -f2)
  if [ -n "$ORDER_ID" ]; then
    docker compose exec -T crdb-1 cockroach sql --insecure -e \
      "SHOW RANGE FOR ROW IN TABLE ticket_rush.orders ('$EVENT_ID'::UUID, '$ORDER_ID'::UUID);" \
      || echo "(SHOW RANGE FOR ROW unsupported here — skipped)"
  fi

  echo
  echo "--- lease distribution across nodes (primary index) ---"
  docker compose exec -T crdb-1 cockroach sql --insecure -e \
    "SELECT lease_holder AS node_id, count(*) AS ranges_with_lease FROM [SHOW RANGES FROM TABLE ticket_rush.orders WITH DETAILS] GROUP BY lease_holder ORDER BY lease_holder;"
} 2>&1 | tee evidence/e3_partitioning.txt
