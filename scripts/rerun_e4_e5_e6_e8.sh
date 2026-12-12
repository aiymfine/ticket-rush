#!/bin/bash
# Rebuild with notifications-idempotency + E6 keepCase fix, clean duplicate
# notifications from the crash-era, re-run E4/E5/E6/E8 for clean evidence.
cd /mnt/c/Users/aiymka/ticket-rush || exit 1
echo '=== [1] mask check ==='
docker compose run --rm --no-deps --entrypoint node node-base -e "
const fs = require('fs');
const files = ['services/notifications/src/index.mjs', 'db/init.sql', 'scripts/encoding_evolution.mjs'];
let bad = false;
for (const f of files) {
  const c = fs.readFileSync('/app/' + f, 'utf8');
  if (c.includes('***')) { console.log('MASKED: ' + f); bad = true; }
}
console.log(bad ? 'MASK CORRUPTION' : 'all clean');
process.exit(bad ? 1 : 0);
" 2>&1 | grep -v Container || exit 1
echo '=== [2] rebuild ==='
docker compose build node-base 2>&1 | tail -2
echo '=== [3] recreate services ==='
docker compose up -d 2>&1 | tail -3
echo '=== [4] settle 25s ==='
sleep 25
echo '=== [5] dedup yesterday duplicate notifications ==='
docker compose exec -T crdb-1 sh -c "cd /cockroach; ./cockroach sql --insecure --host=localhost:26257 -d ticket_rush -e \"
DELETE FROM notifications_log WHERE notification_id NOT IN (SELECT min(notification_id) FROM notifications_log GROUP BY order_id, kind);
SELECT count(*) AS notif_rows FROM notifications_log;\"" 2>&1 | grep -E '^[0-9]+|notif|DELETE' | head -3
echo '=== [6] re-run E4, E5, E6, E8 ==='
for exp in e4_follower_reads e5_e2e_semantics e6_encoding e8_payments_crash; do
  echo ""
  echo "############ RERUN $exp ($(date -u +%H:%M:%S))"
  bash "experiments/$exp.sh"
  echo "############ RERUN_EXIT $exp = $? ($(date -u +%H:%M:%S))"
done
echo ''
echo '=== evidence files after re-run ==='
ls -la evidence/
echo '=== RERUN ALL DONE ==='
