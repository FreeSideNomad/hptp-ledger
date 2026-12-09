#!/usr/bin/env bash
# The deployed stack's `events` topic, created before the ledger's first command and before the
# connector's first write (deploy/stack/compose.yaml's `topics`, in the Connect image for its
# Kafka tools). Left to the connector, the topic is created by its first write: an idempotent
# producer whose first batch fails on a topic whose partition leaders are still settling can
# retry OUT_OF_ORDER_SEQUENCE_NUMBER for ever (KAFKA-14359, with retries and delivery timeout
# at their maximum), and the events of that partition never arrive. The settings are those of
# deploy/debezium/ledger-outbox.json's topic.creation.default.*, which the harness's preflight
# checks. Exits 0 once every partition has a leader and its full ISR. Safe to run again.
set -euo pipefail

BIN=/kafka/bin
TOPIC=events

"$BIN/kafka-topics.sh" --bootstrap-server "$BROKERS" --create --if-not-exists --topic "$TOPIC" \
  --partitions "$LEDGER_EVENTS_PARTITIONS" --replication-factor "$LEDGER_EVENTS_REPLICATION" \
  --config min.insync.replicas="$LEDGER_EVENTS_MIN_ISR" \
  --config cleanup.policy=delete \
  --config retention.ms=604800000 \
  --config segment.ms=86400000 \
  --config message.timestamp.type=LogAppendTime
echo "topics: $TOPIC created (or there already)"

# every partition led, with all its replicas in sync
ready() {
  local d
  d=$("$BIN/kafka-topics.sh" --bootstrap-server "$BROKERS" --describe --topic "$TOPIC") || return 1
  [ "$(echo "$d" | grep -c 'Partition: ')" = "$LEDGER_EVENTS_PARTITIONS" ] || return 1
  ! echo "$d" | grep 'Partition: ' | grep -qE 'Leader: (-1|none)' || return 1
  echo "$d" | grep 'Partition: ' | awk -v rf="$LEDGER_EVENTS_REPLICATION" '
    { for (i = 1; i <= NF; i++) if ($i == "Isr:") n = split($(i + 1), a, ",");
      if (n != rf) bad = 1 }
    END { exit bad }'
}
for _ in $(seq 120); do
  if ready; then
    echo "topics: every partition of $TOPIC has a leader and $LEDGER_EVENTS_REPLICATION in sync"
    exit 0
  fi
  sleep 1
done
echo "topics: $TOPIC's partitions not all led and in sync within 120 s" >&2
exit 1
