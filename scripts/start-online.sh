#!/usr/bin/env bash
# Add Cassandra, streaming and dashboard to already-running ZTM infrastructure.
set -euo pipefail
cd "$(dirname "$0")/.."

[[ -f .env ]] || { echo 'Missing .env (keep your existing .env and secrets).' >&2; exit 1; }

# Do not touch NameNode, NiFi, simulator, Kafka or Airflow; only start new services.
docker compose --profile serving up -d cassandra cassandra-init

# Checkpoint directory is separate from Raw/Cleaned/Enriched and owned by Spark.
# init-hdfs is harmless to run repeatedly. Do not use `down -v`.
docker compose exec -T namenode hdfs dfs -mkdir -p /data/streaming/checkpoints
docker compose exec -T namenode hdfs dfs -chown -R spark:supergroup /data/streaming
# Prepare versioned model storage even if no ML data has been built yet.
bash scripts/prepare-model-hdfs.sh

docker compose --profile serving --profile streaming --profile dashboard up -d --build \
  spark-streaming dashboard

printf '\nDashboard: http://localhost:8501\n'
printf 'Cassandra check: docker compose --profile serving exec cassandra cqlsh -e "DESCRIBE TABLES IN ztm"\n'
printf 'Stream logs: docker compose --profile streaming logs -f spark-streaming\n'
