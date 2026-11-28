#!/usr/bin/env bash
# Start a continuous Structured Streaming driver, with persistent HDFS checkpoints.
set -euo pipefail
exec /opt/spark/bin/spark-submit \
  --master 'local[2]' \
  --driver-memory "${STREAM_DRIVER_MEMORY:-2500m}" \
  --conf 'spark.jars.ivy=/tmp/ztm-ivy-cache' \
  --conf 'spark.sql.shuffle.partitions=4' \
  --conf 'spark.sql.session.timeZone=UTC' \
  --conf 'spark.cassandra.connection.host=cassandra' \
  --conf 'spark.cassandra.connection.localDC=datacenter1' \
  --packages 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1' \
  /opt/project/spark/streaming/online.py
