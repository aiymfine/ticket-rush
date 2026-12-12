#!/bin/bash
# E6 — encoding: protobuf vs JSON size + schema evolution both ways.
set -u
cd "$(dirname "$0")/.." || exit 1
mkdir -p evidence
{
  echo "=== E6: encoding & schema evolution ==="
  date -u
  docker compose run --rm --entrypoint node node-base scripts/encoding_evolution.mjs
  echo "encoding exit code: $?"
} 2>&1 | tee evidence/e6_encoding.txt
