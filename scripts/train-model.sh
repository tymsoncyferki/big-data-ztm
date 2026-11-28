#!/usr/bin/env bash
# Host wrapper: use the SAME Spark batch image and shared lock as Airflow.
set -euo pipefail
cd "$(dirname "$0")/.."
bash scripts/prepare-model-hdfs.sh
docker compose --profile analytics run --rm --no-deps batch-runner \
  bash /opt/project/scripts/run-model.sh "$@"
