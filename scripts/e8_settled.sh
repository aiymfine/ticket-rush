#!/bin/bash
# Settled-state verification for E8: the in-script checks run while the
# async pipeline (payments -> Kafka -> orders/notifications) is still
# draining; this appends the fully-settled numbers to the evidence file.
cd /mnt/c/Users/aiymka/ticket-rush || exit 1
sleep 90
{
  echo ""
  echo "--- settled 90s later: async pipeline fully drained ---"
  date -u
  echo "--- stuck orders (PENDING_PAYMENT older than 6 min) — expect 0 ---"
  docker compose exec -T crdb-1 cockroach sql --insecure -e \
    "SELECT count(*) AS stuck FROM ticket_rush.orders WHERE status = 'PENDING_PAYMENT' AND placed_at < now() - interval '6 minutes';"
  echo "--- order status breakdown for the event ---"
  docker compose exec -T crdb-1 cockroach sql --insecure -e \
    "SELECT status, count(*) AS n FROM ticket_rush.orders WHERE event_id = (SELECT event_id FROM ticket_rush.events WHERE slug='indie-wave') GROUP BY status ORDER BY status;"
  echo "--- confirmed orders vs confirmation notifications (settled) ---"
  docker compose exec -T crdb-1 cockroach sql --insecure -e \
    "SELECT (SELECT count(*) FROM ticket_rush.orders WHERE status='CONFIRMED') AS confirmed_orders, (SELECT count(*) FROM ticket_rush.notifications_log WHERE kind='ORDER_CONFIRMED') AS confirmation_notifications;"
  echo "--- consumer group lag (all should be 0) ---"
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group orders-results 2>/dev/null | head -5
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group notifications 2>/dev/null | head -5
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group payments 2>/dev/null | head -5
} 2>&1 | tee -a evidence/e8_payments_crash.txt
