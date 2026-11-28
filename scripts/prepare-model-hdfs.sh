#!/usr/bin/env bash
# Development HDFS permission bootstrap for model registry (not destructive).
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose exec -T namenode hdfs dfs -mkdir -p /data/models/delay_prediction/versions
docker compose exec -T namenode hdfs dfs -chown -R spark:supergroup /data/models
docker compose exec -T namenode hdfs dfs -chmod -R g+rwX /data/models
