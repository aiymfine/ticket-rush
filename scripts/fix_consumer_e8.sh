#!/bin/bash
# Deploy the kafka.mjs consumer-crash fix (isRetryableDbError import +
# in-place retry with backoff + exit-on-persistent-failure so Docker
# restarts the service) and re-run E8 with a live consumer.
cd /mnt/c/Users/aiymka/ticket-rush || exit 1

echo '=== [1] rebuild image with the consumer fix ==='
docker compose build node-base 2>&1 | tail -2

echo '=== [2] recreate all node services on the new image ==='
docker compose up -d 2>&1 | tail -6

echo '=== [3] health + consumer backlog drain (60s) ==='
sleep 60

echo '=== [4] consumer group lag after drain ==='
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group orders-results 2>/dev/null | head -6 || echo 'CLI not available'
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group notifications 2>/dev/null | head -6 || echo 'CLI not available'

echo '=== [5] clean state-inconsistent notifications ==='
docker compose exec -T crdb-1 cockroach sql --insecure -e "
DELETE FROM ticket_rush.notifications_log WHERE kind = 'ORDER_CONFIRMED' AND order_id NOT IN (SELECT order_id FROM ticket_rush.orders WHERE status = 'CONFIRMED');
DELETE FROM ticket_rush.notifications_log WHERE kind = 'PAYMENT_FAILED' AND order_id NOT IN (SELECT order_id FROM ticket_rush.orders WHERE status = 'CANCELLED');
DELETE FROM ticket_rush.notifications_log WHERE kind = 'RESERVATION_EXPIRED' AND order_id NOT IN (SELECT order_id FROM ticket_rush.orders WHERE status = 'EXPIRED');
SELECT (SELECT count(*) FROM ticket_rush.orders WHERE status='CONFIRMED') AS confirmed, (SELECT count(*) FROM ticket_rush.notifications_log WHERE kind='ORDER_CONFIRMED') AS confirm_notifs;"

echo '=== [6] re-run E8 with a live consumer ==='
bash experiments/e8_payments_crash.sh
echo '=== FIX+E8 DONE ==='
