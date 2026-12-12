#!/bin/bash
# Deploy the analytics minuteBucket fix (protobuf-Long -> Number), rewind
# the analytics consumer group to earliest, and verify that the full
# history reprocesses idempotently into sales_rollup (dedup gate on).
cd /mnt/c/Users/aiymka/ticket-rush || exit 1

echo '=== [0] sales_rollup BEFORE (expected ~0: analytics never worked) ==='
docker compose exec -T crdb-1 cockroach sql --insecure -d ticket_rush -e "SELECT count(*) AS rollup_rows_before, sum(orders_placed) AS placed_before FROM sales_rollup;"

echo '=== [1] rebuild image with the minuteBucket fix ==='
docker compose build node-base 2>&1 | tail -2

echo '=== [2] stop analytics (release the consumer group) ==='
docker compose stop analytics 2>&1 | tail -2
sleep 3

echo '=== [3] rewind analytics group offsets to earliest ==='
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group analytics --reset-offsets --to-earliest --execute --all-topics 2>&1 | tail -8

echo '=== [4] recreate analytics on the new image ==='
docker compose up -d analytics 2>&1 | tail -3

echo '=== [5] drain (90s) ==='
sleep 90

echo '=== [6] analytics metrics after drain ==='
docker compose exec -T gateway wget -qO- http://analytics:8084/api/metrics
echo

echo '=== [7] rollup + dedup state after reprocess ==='
docker compose exec -T crdb-1 cockroach sql --insecure -d ticket_rush -e "SELECT count(*) AS rollup_rows, sum(orders_placed) AS placed, sum(tickets_sold) AS sold, sum(revenue) AS revenue FROM sales_rollup; SELECT count(*) AS dedup_rows FROM analytics_dedup;"

echo '=== [8] stats endpoint sanity ==='
docker compose exec -T gateway wget -qO- http://analytics:8084/api/stats 2>&1 | head -c 400
echo
echo '=== ANALYTICS FIX DONE ==='
