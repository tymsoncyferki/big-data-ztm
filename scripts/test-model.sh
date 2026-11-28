#!/usr/bin/env bash
# Run same PySpark inference adapter without live Kafka/Cassandra.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose --profile analytics run --rm --no-deps batch-runner \
  /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 2g \
  /opt/project/spark/ml/smoke_inference.py
