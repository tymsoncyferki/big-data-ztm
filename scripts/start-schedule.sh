#!/usr/bin/env bash
# Start Airflow (LocalExecutor + PostgreSQL) in Docker Compose.
set -euo pipefail
cd "$(dirname "$0")/.."

[[ -f .env ]] || { echo 'Missing .env (copy .env.example first).' >&2; exit 1; }
set -a
# shellcheck disable=SC1091
source .env
set +a
for name in AIRFLOW_DB_PASSWORD AIRFLOW_JWT_SECRET; do
  value="${!name:-}"
  if [[ -z "$value" || "$value" == REPLACE_* || "$value" == change_this_before_enabling_airflow ]]; then
    echo "Set $name in .env to a unique value (openssl rand -hex 32)." >&2
    exit 1
  fi
done

# Avoid two competing quarter-hour schedulers after an upgrade from the old stack.
legacy="$(docker ps -q --filter label=com.docker.compose.project=big-data-ztm \
  --filter label=com.docker.compose.service=batch-scheduler)"
if [[ -n "$legacy" ]]; then
  echo 'Stopping the previous Python scheduler container...'
  docker stop $legacy
fi

# Needed by DockerOperator to access the host Docker socket without root UID.
if [[ -S /var/run/docker.sock ]]; then
  export DOCKER_GID="$(stat -c '%g' /var/run/docker.sock)"
fi

docker compose --profile analytics build batch-runner
docker compose --profile orchestration up -d --build \
  airflow-postgres airflow-init airflow-api-server airflow-dag-processor airflow-scheduler
# Preserve the existing optional HDFS heartbeat from the scheduler profile.
docker compose --profile scheduler up -d --no-deps heartbeat

echo 'Airflow: http://localhost:8080 (admin; see docs/airflow.md for password).'
echo 'DAG: ztm_spark_batch, every 15 minutes UTC, max 1 active run.'
