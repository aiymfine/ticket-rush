#!/bin/bash
# Reset flash-neon (E1's event) to a pristine state after the crash-era run.
cd /mnt/c/Users/aiymka/ticket-rush || exit 1
docker compose exec -T crdb-1 sh -c "cd /cockroach; ./cockroach sql --insecure --host=localhost:26257 -d ticket_rush -e \"
DELETE FROM notifications_log WHERE order_id IN (SELECT order_id FROM orders WHERE event_id = (SELECT event_id FROM events WHERE slug='flash-neon'));
DELETE FROM payments WHERE event_id = (SELECT event_id FROM events WHERE slug='flash-neon');
DELETE FROM sales_rollup WHERE event_id = (SELECT event_id FROM events WHERE slug='flash-neon');
DELETE FROM orders WHERE event_id = (SELECT event_id FROM events WHERE slug='flash-neon');
UPDATE events SET available = total_capacity WHERE slug='flash-neon';
SELECT slug, total_capacity, available FROM events WHERE slug='flash-neon';\"" 2>&1 | grep -E '^[a-z]|^[0-9]|flash' | head -5
