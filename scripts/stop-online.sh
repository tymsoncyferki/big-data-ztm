#!/usr/bin/env bash
# Stop only online components; retains Cassandra volume and HDFS checkpoints.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose --profile serving --profile streaming --profile dashboard stop spark-streaming dashboard
# Cassandra is left running so saved data and read-only queries remain available.
