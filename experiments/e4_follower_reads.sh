#!/bin/bash
# E4 — read replicas in action: while a write storm runs, compare
# strong (leaseholder) vs follower (bounded staleness) vs historical
# (AS OF SYSTEM TIME) catalogue reads.
set -u
cd "$(dirname "$0")/.." || exit 1
mkdir -p evidence
{
  echo "=== E4: follower / historical reads under write load ==="
  date -u
  docker compose run --rm --entrypoint node node-base \
    scripts/follower_reads_probe.mjs --url http://gateway:8080 --event dq-steppe \
    --buyers 400 --concurrency 60 --seconds 30
} 2>&1 | tee evidence/e4_follower_reads.txt
