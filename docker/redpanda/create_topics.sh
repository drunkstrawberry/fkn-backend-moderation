#!/bin/sh
set -eu

cd "$(dirname "$0")/../.."
docker compose exec -T redpanda rpk topic create moderation.requests -p 3 --if-not-exists
docker compose exec -T redpanda rpk topic create moderation.requests.dlq -p 1 --if-not-exists
