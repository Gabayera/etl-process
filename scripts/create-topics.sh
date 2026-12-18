#!/usr/bin/env bash
set -euo pipefail
TOPIC="${1:-events.raw}"
DLQ_TOPIC="${2:-events.dlq}"

for T in "$TOPIC" "$DLQ_TOPIC"; do
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --create --if-not-exists \
    --topic "$T" \
    --partitions 3 \
    --replication-factor 1
done