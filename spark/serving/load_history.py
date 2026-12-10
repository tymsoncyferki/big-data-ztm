"""One-off historical serving aggregation of already-detected stop visits.

Only dates explicitly requested (or the most recent 7 UTC days) are read.
Cassandra primary key (service_date, route_short_name) makes retries idempotent.
Run after Stage 3 has populated HDFS /data/enriched/stop_visits.
"""
import argparse
import logging
import os
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession, functions as F

LOG = logging.getLogger("ztm-history")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--days", type=int, default=7, help="UTC calendar days to aggregate")
    args = p.parse_args()
    if args.days < 1 or args.days > 90:
        p.error("--days must be between 1 and 90")
    base = os.getenv("HDFS_BASE", "hdfs://namenode:8020").rstrip("/")
    spark = SparkSession.builder.appName("ztm-route-history").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        root = f"{base}/data/enriched/stop_visits"
        jvm = spark._jvm
        conf = spark.sparkContext._jsc.hadoopConfiguration()
        end = datetime.now(ZoneInfo("Europe/Warsaw")).date()
        start = end - timedelta(days=args.days - 1)
        # GTFS can include 24:xx+ stop times: read neighbouring UTC partitions.
        partition_start = start - timedelta(days=1)
        partition_end = end + timedelta(days=2)
        days = [(partition_start + timedelta(days=i)).isoformat()
                for i in range((partition_end - partition_start).days + 1)]
        paths = []
        for d in days:
            path = jvm.org.apache.hadoop.fs.Path(f"{root}/date={d}")
            if path.getFileSystem(conf).exists(path):
                paths.append(str(path))
        if not paths:
            LOG.warning("No stop_visits partitions for %s, nothing to load", days)
            return
        src = spark.read.option("basePath", root).parquet(*paths)
        groups = (
            src.filter(F.col("route_short_name").isNotNull() & F.col("delay_s").isNotNull())
            .filter(F.to_date("service_date").between(start.isoformat(), end.isoformat()))
            .groupBy(F.date_format("service_date", "yyyy-MM-dd").alias("service_date"), "route_short_name")
            .agg(
                F.count("*").cast("long").alias("visits"),
                F.avg("delay_s").cast("double").alias("mean_delay_s"),
                F.expr("percentile_approx(delay_s, 0.5)").cast("double").alias("median_delay_s"),
                F.avg((F.col("delay_s") > 60).cast("double")).alias("late_share"),
            )
        )
        (groups.write.format("org.apache.spark.sql.cassandra")
         .options(keyspace="ztm", table="route_daily_delays")
         .mode("append").save())
        LOG.info("Historical route summaries published for service dates %s..%s", start, end)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
