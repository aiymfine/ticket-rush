#!/bin/bash
# Pull all images for the TicketRush stack (bash, because PS 5.1 has no '||').
set -x
docker pull cockroachdb/cockroach:latest-v24.3 || docker pull cockroachdb/cockroach:v24.3.6 || docker pull cockroachdb/cockroach:v23.2.8
echo '===CRDB_PULL_DONE==='
docker pull apache/kafka:3.7.0
echo '===KAFKA_PULL_DONE==='
docker pull node:20-alpine
echo '===NODE_PULL_DONE==='
docker images --format '{{.Repository}}:{{.Tag}}\t{{.Size}}' | grep -E 'cockroach|kafka|node'
