#!/usr/bin/env bash
# Stop orchestration without stopping Spark, HDFS, Kafka or NiFi.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose --profile orchestration --profile scheduler stop \
  airflow-scheduler airflow-dag-processor airflow-api-server airflow-postgres heartbeat
# Stop any leftover legacy loop container from before the migration.
legacy="$(docker ps -q --filter label=com.docker.compose.project=big-data-ztm \
  --filter label=com.docker.compose.service=batch-scheduler)"
if [[ -n "$legacy" ]]; then docker stop $legacy; fi
echo 'Airflow scheduling stopped; existing HDFS, Kafka and NiFi services remain running.'
