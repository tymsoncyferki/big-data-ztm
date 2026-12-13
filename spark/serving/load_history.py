"""Historical statistics: HDFS stop_visits -> daily partial sums -> Cassandra.

Step 1: for every service date (by default yesterday and the day before) we sum
visits, delays and late visits per route, route x hour and stop. The sums are
saved in HDFS /data/aggregated/history_<name>/service_date=YYYY-MM-DD and a rerun
overwrites the whole day, so the sums are never counted twice.
The day before yesterday is recomputed too, in case the batch was late with it.
The daily weather (Warsaw local day) is saved the same way in history_weather.

Step 2: the partial sums are added up and written to Cassandra:
daily trends for all days (city trend joined with weather), rankings and hour
profiles for the last N days.
Mean = sum(delay_sum_s) / sum(visits), shares the same way (no median).

Manual backfill: load-history.sh --start 2026-11-15
"""
import argparse
import logging
import os
import sys
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import Column, DataFrame, SparkSession, functions as F

# shared precipitation thresholds live in spark/ml/ml_common.py
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "ml"))
from ml_common import is_precipitation  # noqa: E402

LOG = logging.getLogger("ztm-history")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

# partial sums kept per day: name -> grouping columns
PARTIALS = {
    "route": ["route_short_name", "vehicle"],
    "route_hour": ["route_short_name", "hour_local"],
    "stop": ["stop_id"],
}
METRICS = ["visits", "mean_delay_s", "on_time_share", "late_share", "very_late_share"]
INCOMPLETE_RATIO = 0.85  # day with less than 85% of normal visits = gaps in collection


def path_exists(spark: SparkSession, path: str) -> bool:
    jvm = spark._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(conf).exists(p)


def read_visits(spark: SparkSession, base: str, day: date) -> DataFrame | None:
    """Stop visits of one service date. Night trips (until ~4:00) and the UTC
    shift put them into neighbouring UTC partitions, so we read day-1 .. day+1."""
    root = f"{base}/data/enriched/stop_visits"
    paths = [f"{root}/date={day + timedelta(days=i)}" for i in (-1, 0, 1)]
    paths = [p for p in paths if path_exists(spark, p)]
    if not paths:
        return None
    visits = spark.read.option("basePath", root).parquet(*paths)
    return (
        visits.filter(F.col("service_date") == F.lit(day.isoformat()).cast("date"))
        .filter(F.col("route_short_name").isNotNull() & F.col("delay_s").isNotNull())
        .withColumn("vehicle", F.when(F.col("route_type") == 0, "tram").otherwise("bus"))
        .withColumn("hour_local", F.hour(F.from_utc_timestamp("visit_time_utc", "Europe/Warsaw")))
    )


def save_partials(spark: SparkSession, base: str, day: date) -> None:
    visits = read_visits(spark, base, day)
    if visits is None:
        LOG.warning("No stop_visits for service date %s, skipped", day)
        return
    visits = visits.cache()
    for name, cols in PARTIALS.items():
        sums = (
            visits.groupBy(*cols)
            .agg(
                F.count("*").alias("visits"),
                F.sum("delay_s").cast("long").alias("delay_sum_s"),
                F.sum(F.col("delay_s").between(-60, 180).cast("long")).alias("on_time"),
                F.sum((F.col("delay_s") > 180).cast("long")).alias("late_3min"),
                F.sum((F.col("delay_s") > 600).cast("long")).alias("late_10min"),
            )
            .withColumn("service_date", F.lit(day.isoformat()))
        )
        # dynamic partition overwrite: only this service_date is replaced
        (sums.write.mode("overwrite").partitionBy("service_date")
         .parquet(f"{base}/data/aggregated/history_{name}"))
    visits.unpersist()
    LOG.info("Partial sums saved for service date %s", day)


def save_weather(spark: SparkSession, base: str, day: date) -> None:
    """Weather of one Warsaw local day: mean air temperature, minimal road
    temperature and share of measurements with precipitation.
    Valid ranges as in the batch EDA, values outside are sensor glitches."""
    root = f"{base}/data/cleaned/weather_observations"
    # local day starts at 23:00 or 22:00 UTC of the previous day
    paths = [f"{root}/date={day + timedelta(days=i)}" for i in (-1, 0)]
    paths = [p for p in paths if path_exists(spark, p)]
    if not paths:
        LOG.warning("No weather for %s, skipped", day)
        return
    local_day = F.to_date(F.from_utc_timestamp("event_time_utc", "Europe/Warsaw"))
    weather = (
        spark.read.option("basePath", root).parquet(*paths)
        .filter(local_day == F.lit(day.isoformat()).cast("date"))
    )
    precip = F.col("int_opadu")
    daily = (
        weather.agg(
            F.avg(F.when(F.col("temp_pow").between(-50, 60), F.col("temp_pow"))).alias("temp_air_mean"),
            F.min(F.when(F.col("temp_naw").between(-50, 90), F.col("temp_naw"))).alias("temp_road_min"),
            # 1 = precipitation, 0 = none, null = no valid measurement (skipped by avg)
            F.avg(F.when(precip.between(0, 500),
                         is_precipitation(F.col("station_id"), precip).cast("double"))).alias("precip_share"),
        )
        .withColumn("service_date", F.lit(day.isoformat()))
    )
    (daily.write.mode("overwrite").partitionBy("service_date")
     .parquet(f"{base}/data/aggregated/history_weather"))
    LOG.info("Weather saved for %s", day)


def sum_partials() -> list[Column]:
    return [F.sum(c).alias(c) for c in ["visits", "delay_sum_s", "on_time", "late_3min", "late_10min"]]


def add_metrics(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("mean_delay_s", F.col("delay_sum_s") / F.col("visits"))
        .withColumn("on_time_share", F.col("on_time") / F.col("visits"))
        .withColumn("late_share", F.col("late_3min") / F.col("visits"))
        .withColumn("very_late_share", F.col("late_10min") / F.col("visits"))
    )


def add_weekend(df: DataFrame) -> DataFrame:
    # dayofweek: 1 = Sunday, 7 = Saturday
    return df.withColumn("is_weekend", F.dayofweek(F.to_date("service_date")).isin(1, 7))


def write_cassandra(df: DataFrame, table: str, truncate: bool = False) -> None:
    writer = df.write.format("org.apache.spark.sql.cassandra").options(keyspace="ztm", table=table)
    if truncate:
        # whole table is rewritten, so routes / stops which disappeared do not stay
        writer = writer.mode("overwrite").option("confirm.truncate", "true")
    else:
        writer = writer.mode("append")
    writer.save()
    LOG.info("Written ztm.%s", table)


def publish(spark: SparkSession, base: str, end: date, window_days: int) -> None:
    agg = f"{base}/data/aggregated"
    if not path_exists(spark, f"{agg}/history_route"):
        LOG.warning("No partial sums in %s yet, nothing to publish", agg)
        return
    route = spark.read.parquet(f"{agg}/history_route")

    # daily trends for all collected days
    route_daily = add_metrics(route)
    write_cassandra(route_daily.select("service_date", "route_short_name", "vehicle", *METRICS),
                    "route_daily_delays")

    city = add_weekend(add_metrics(route.groupBy("service_date").agg(*sum_partials())))
    normal = city.groupBy("is_weekend").agg(F.percentile_approx("visits", 0.5).alias("normal_visits"))
    city = (city.join(normal, "is_weekend")
            .withColumn("incomplete", F.col("visits") < INCOMPLETE_RATIO * F.col("normal_visits")))
    weather_cols = ["temp_air_mean", "temp_road_min", "precip_share"]
    if path_exists(spark, f"{agg}/history_weather"):
        weather = spark.read.parquet(f"{agg}/history_weather")
        city = city.join(weather, "service_date", "left")
    else:
        for col in weather_cols:
            city = city.withColumn(col, F.lit(None).cast("double"))
    write_cassandra(city.select("service_date", "incomplete", *METRICS, *weather_cols), "city_daily_delays")

    # rankings and hour profile for the last window_days days
    start = (end - timedelta(days=window_days - 1)).isoformat()
    in_window = F.col("service_date").between(start, end.isoformat())
    period = [F.lit(start).alias("period_start"), F.lit(end.isoformat()).alias("period_end")]

    routes = add_metrics(route.filter(in_window).groupBy("route_short_name", "vehicle").agg(*sum_partials()))
    write_cassandra(routes.select("route_short_name", "vehicle", *period, *METRICS),
                    "route_delays", truncate=True)

    hours = add_weekend(spark.read.parquet(f"{agg}/history_route_hour").filter(in_window))
    hours = add_metrics(hours.groupBy("route_short_name", "is_weekend", "hour_local").agg(*sum_partials()))
    write_cassandra(hours.select("route_short_name", "is_weekend", "hour_local", *METRICS),
                    "route_hour_delays", truncate=True)

    # stop names and coordinates from GTFS (any feed version, they rarely change)
    gtfs_stops = (spark.read.parquet(f"{base}/data/cleaned/gtfs_stops")
                  .select("stop_id", "stop_name", F.col("stop_lat").alias("lat"), F.col("stop_lon").alias("lon"))
                  .dropDuplicates(["stop_id"]))
    stop = spark.read.parquet(f"{agg}/history_stop").filter(in_window)
    stops = add_metrics(stop.groupBy("stop_id").agg(*sum_partials())).join(gtfs_stops, "stop_id", "left")
    write_cassandra(stops.select("stop_id", "stop_name", "lat", "lon", *period, *METRICS),
                    "stop_delays", truncate=True)
    LOG.info("Historical statistics published, window %s..%s", start, end)


def main():
    yesterday = datetime.now(ZoneInfo("Europe/Warsaw")).date() - timedelta(days=1)
    p = argparse.ArgumentParser()
    p.add_argument("--start", type=date.fromisoformat, default=yesterday - timedelta(days=1),
                   help="first service date to recompute (default: day before yesterday)")
    p.add_argument("--end", type=date.fromisoformat, default=yesterday,
                   help="last service date to recompute (default: yesterday)")
    p.add_argument("--window-days", type=int, default=28, help="days used for rankings and hour profile")
    args = p.parse_args()
    if args.start > args.end:
        p.error("--start must not be after --end")
    if args.window_days < 1:
        p.error("--window-days must be at least 1")

    base = os.getenv("HDFS_BASE", "hdfs://namenode:8020").rstrip("/")
    spark = SparkSession.builder.appName("ztm-history").getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    # keep service_date partitions as plain strings when reading them back
    spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
    try:
        # one day at a time, so memory is needed only for a single day
        day = args.start
        while day <= args.end:
            save_partials(spark, base, day)
            save_weather(spark, base, day)
            day += timedelta(days=1)
        publish(spark, base, yesterday, args.window_days)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
