#!/usr/bin/env bash
# Run after batch ML creates /data/enriched/stop_visits.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose --profile serving-tools --profile serving run --rm history-loader \
  bash /opt/project/scripts/run-history.sh "$@"
