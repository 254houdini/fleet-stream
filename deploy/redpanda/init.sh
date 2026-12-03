#!/usr/bin/env bash
# Runs once after Redpanda is healthy (service redpanda-init). Idempotent: safe to run again.
set -euo pipefail

BROKERS="-X brokers=redpanda:9092"
ADMIN="-X admin.hosts=redpanda:9644"

# dev-container mode turns on topic auto-creation. Turn it off so a typo in a topic name fails
# loudly instead of silently creating a topic with the wrong partition count.
rpk cluster config set auto_create_topics_enabled false $ADMIN

# dev-container mode also turns on write caching, which acknowledges acks=all writes before they
# are fsynced. Turn it off (ADR-0001: zero lost events). This is only half of durability: the
# mode's --unsafe-bypass-fsync startup flag must also be off, and that is set in docker-compose.yml.
rpk cluster config set write_caching_default false $ADMIN

# create_topic NAME PARTITIONS: creates the topic if missing, then checks its partition count.
create_topic() {
    local name=$1 partitions=$2
    if rpk topic describe "$name" $BROKERS >/dev/null 2>&1; then
        echo "topic $name already exists"
    else
        rpk topic create "$name" --partitions "$partitions" --replicas 1 $BROKERS
    fi

    local actual
    actual=$(rpk topic describe "$name" --print-summary $BROKERS | awk '$1 == "PARTITIONS" {print $2}')
    if [ "$actual" != "$partitions" ]; then
        echo "ERROR: $name has $actual partitions, expected $partitions" >&2
        exit 1
    fi
    echo "topic $name: $actual partitions"
}

create_topic "$PINGS_TOPIC" "$PINGS_PARTITIONS"

# Dead-letter topic for records the consumer can never decode. Nothing reads it in order,
# so one partition is enough.
create_topic "$DLQ_TOPIC" 1
