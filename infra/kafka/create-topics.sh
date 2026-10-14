#!/bin/bash
# Creates the four Pulse topics. Idempotent: re-running is a no-op.
#
# Partition key is device_id, so every device's events stay ordered inside one
# partition. Partition COUNT scales with throughput, not with device count:
# 3 partitions hold 200 device keys just as well as they hold a million.
set -euo pipefail
BS="${KAFKA_BOOTSTRAP:-kafka:9092}"
K=/opt/kafka/bin/kafka-topics.sh

create () {
  local name="$1" parts="$2" retention_ms="$3" desc="$4"
  if $K --bootstrap-server "$BS" --list | grep -qx "$name"; then
    echo "  = $name already exists"
  else
    $K --bootstrap-server "$BS" --create \
       --topic "$name" --partitions "$parts" --replication-factor 1 \
       --config retention.ms="$retention_ms" >/dev/null
    echo "  + $name  ($parts partitions, retention $((retention_ms/3600000))h)  - $desc"
  fi
}

echo "creating topics on $BS"
create raw-events     3 86400000 "every raw line, unmutated, replay source"
create ingest-ledger  1 86400000 "connect/disconnect events, explains reconnect gaps"
create valid-events   3 86400000 "passed schema, type and range checks"
create dlq-events     3 604800000 "rejected, with a reason; kept 7d for inspection"
echo "done"
$K --bootstrap-server "$BS" --list | sed 's/^/  /'
