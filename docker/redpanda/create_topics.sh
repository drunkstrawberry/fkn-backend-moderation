#!/bin/sh
set -eu

cd "$(dirname "$0")/../.."

create_topic() {
    topics=$(docker compose exec -T redpanda rpk topic list)
    if printf '%s\n' "$topics" | awk -v topic="$1" -v partitions="$2" \
        '$1 == topic && $2 == partitions { found = 1 } END { exit !found }'; then
        return
    fi
    docker compose exec -T redpanda rpk topic create "$1" -p "$2"
}

create_topic "${MODERATION_TOPIC:-moderation.requests}" 3
create_topic "${MODERATION_DLQ_TOPIC:-moderation.requests.dlq}" 1
