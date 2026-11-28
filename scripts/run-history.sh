#!/usr/bin/env bash
# One-off historical aggregation: HDFS stop_visits -> Cassandra.
set -euo pipefail
mkdir -p /var/lock/ztm
exec 9>/var/lock/ztm/batch.lock
flock -x -w 1800 9
exec /opt/spark/bin/spark-submit \
  --master 'local[2]' \
  --driver-memory 2g \
  --conf 'spark.jars.ivy=/tmp/ztm-ivy-cache' \
  --conf 'spark.sql.shuffle.partitions=4' \
  --conf 'spark.sql.session.timeZone=UTC' \
  --conf 'spark.cassandra.connection.host=cassandra' \
  --conf 'spark.cassandra.connection.localDC=datacenter1' \
  --packages 'com.datastax.spark:spark-cassandra-connector_2.12:3.5.1' \
  /opt/project/spark/serving/load_history.py "$@"
