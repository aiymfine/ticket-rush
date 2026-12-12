#!/bin/bash
# Final pass: rebuild with E4-paren + payments stale-decline fixes, clean
# state-inconsistent notifications, recreate payments, re-run E4 + E8.
cd /mnt/c/Users/aiymka/ticket-rush || exit 1
echo '=== [1] mask check ==='
docker compose run --rm --no-deps --entrypoint node node-base -e "
const fs = require('fs');
const files = ['services/payments/src/index.mjs', 'scripts/follower_reads_probe.mjs', 'docker-compose.yml'];
let bad = false;
for (const f of files) {
  const c = fs.readFileSync('/app/' + f, 'utf8');
  if (c.includes('***')) { console.log('MASKED: ' + f); bad = true; }
}
console.log(bad ? 'MASK CORRUPTION' : 'all clean');
process.exit(bad ? 1 : 0);
" 2>&1 | grep -v Container || exit 1
echo '=== [2] node syntax check on the probe ==='
docker compose run --rm --no-deps --entrypoint node node-base --check /app/scripts/follower_reads_probe.mjs && echo 'probe syntax OK'
echo '=== [3] rebuild ==='
docker compose build node-base 2>&1 | tail -2
echo '=== [4] recreate payments ==='
docker compose up -d payments 2>&1 | tail -2
echo '=== [5] clean state-inconsistent notifications ==='
docker compose exec -T crdb-1 cockroach sql --insecure -e "
DELETE FROM ticket_rush.notifications_log WHERE kind = 'ORDER_CONFIRMED' AND order_id NOT IN (SELECT order_id FROM ticket_rush.orders WHERE status = 'CONFIRMED');
DELETE FROM ticket_rush.notifications_log WHERE kind = 'PAYMENT_FAILED' AND order_id NOT IN (SELECT order_id FROM ticket_rush.orders WHERE status = 'CANCELLED');
DELETE FROM ticket_rush.notifications_log WHERE kind = 'RESERVATION_EXPIRED' AND order_id NOT IN (SELECT order_id FROM ticket_rush.orders WHERE status = 'EXPIRED');
SELECT (SELECT count(*) FROM ticket_rush.orders WHERE status='CONFIRMED') AS confirmed, (SELECT count(*) FROM ticket_rush.notifications_log WHERE kind='ORDER_CONFIRMED') AS confirm_notifs;"
echo '=== [6] settle 20s (payments drains with stale-decline) ==='
sleep 20
echo '=== [7] re-run E4 and E8 ==='
for exp in e4_follower_reads e8_payments_crash; do
  echo ""
  echo "############ FINAL $exp ($(date -u +%H:%M:%S))"
  bash "experiments/$exp.sh"
  echo "############ FINAL_EXIT $exp = $? ($(date -u +%H:%M:%S))"
done
echo ''
echo '=== evidence files after final pass ==='
ls -la evidence/
echo '=== FINAL PASS DONE ==='
