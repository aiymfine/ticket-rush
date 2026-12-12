#!/bin/bash
# Run all experiments E1-E8 sequentially, collecting evidence.
cd /mnt/c/Users/aiymka/ticket-rush || exit 1
mkdir -p evidence
for exp in e1_oversell e2_kill_db_node e3_partitioning e4_follower_reads e5_e2e_semantics e6_encoding e7_load_levels e8_payments_crash; do
  echo ""
  echo "############################################ START $exp ($(date -u +%H:%M:%S))"
  bash "experiments/$exp.sh"
  echo "############################################ EXIT $exp = $? ($(date -u +%H:%M:%S))"
done
echo ''
echo '=== evidence files ==='
ls -la evidence/
echo '=== ALL EXPERIMENTS DONE ==='
