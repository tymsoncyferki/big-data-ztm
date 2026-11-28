#!/usr/bin/env bash
# Inside the existing Spark image, run a one-off real/mock training job.
set -euo pipefail
exec /opt/spark/bin/spark-submit \
  --master 'local[2]' --driver-memory "${ML_DRIVER_MEMORY:-2g}" \
  --conf 'spark.sql.shuffle.partitions=4' \
  --conf 'spark.sql.session.timeZone=UTC' \
  /opt/project/spark/ml/train_model.py "$@"
