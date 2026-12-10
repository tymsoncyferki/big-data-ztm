"""Enrich a GPS micro-batch with past motion, GTFS and environment features.

Uses the same batch Spark feature-engineering functions and 30-second/minute
source data. Cassandra holds a bounded rolling history (TTL 48 h). Missing
weather/air readings are explicit rather than invented values. No future labels
are loaded during online prediction.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from gps_history_cache import HISTORY_COLUMNS

from delay_estimation import detect_stop_visits
from feature_engineering import (
    add_delay_change, add_lookup_keys, add_motion_features, add_time_features,
    attach_past_visit_context, join_air, join_weather,
)
from ml_common import DEFAULT_AIR_PARAMS, DEFAULT_CONFIRM_LAG_S, LOOKUP_CELL_DEG

HISTORY_MINUTES = int(os.getenv("ONLINE_HISTORY_MINUTES", "20"))
SHARDS = int(os.getenv("STREAM_SHARDS", "8"))
if not 5 <= HISTORY_MINUTES <= 120:
    raise ValueError("ONLINE_HISTORY_MINUTES must be 5..120")


def _hour_keys(first: int, last: int) -> list[str]:
    """Exact UTC hour partitions for an event-time range."""
    start = datetime.fromtimestamp(first, timezone.utc).replace(minute=0, second=0, microsecond=0)
    finish = datetime.fromtimestamp(last, timezone.utc).replace(minute=0, second=0, microsecond=0)
    keys = []
    while start <= finish:
        keys.append(start.strftime("%Y-%m-%d-%H"))
        start += timedelta(hours=1)
    return keys


def _read_recent(spark: SparkSession, name: str, hours: list[str]) -> DataFrame:
    # Both fields of Cassandra's compound partition key are constrained.
    return (spark.read.format("org.apache.spark.sql.cassandra")
            .options(keyspace="ztm", table=name).load()
            .filter(F.col("hour_bucket").isin(hours))
            .filter(F.col("shard").isin(list(range(SHARDS)))))


def _bounds(frame: DataFrame) -> tuple[int, int]:
    row = frame.agg(F.min(F.col("event_time").cast("long")).alias("start"),
                    F.max(F.col("event_time").cast("long")).alias("end")).first()
    return int(row["start"]), int(row["end"])


def read_recent_gps(spark: SparkSession, first: int, last: int) -> DataFrame:
    """Authoritative cold-start/fallback history from Cassandra."""
    return (_read_recent(spark, "gps_by_hour", _hour_keys(first - HISTORY_MINUTES * 60, last))
            .filter(F.col("event_time").cast("long").between(first - HISTORY_MINUTES * 60, last))
            .select(*HISTORY_COLUMNS))


def enrich_online(
    frame: DataFrame, schedule: DataFrame | None, *, recent_override: DataFrame | None = None
) -> DataFrame:
    """Features for current GPS; optional equivalent bounded history from cache."""
    spark = frame.sparkSession
    first, last = _bounds(frame)
    active_trips = frame.select("trip_id", "side_number", "service_date").distinct()
    source = recent_override if recent_override is not None else read_recent_gps(spark, first, last)
    # Keep this predicate identical for cached and Cassandra history; the cache
    # has already selected active keys, but the semi-join is harmless in both modes.
    recent = (source
              .filter(F.col("event_time").cast("long").between(first - HISTORY_MINUTES * 60, last))
              .join(F.broadcast(active_trips), ["trip_id", "side_number", "service_date"], "left_semi")
              .select(*HISTORY_COLUMNS)
              .withColumn("_current", F.lit(0)))
    current = frame.withColumn("_current", F.lit(1))
    # Current data wins if a retried offset already exists in Cassandra.
    all_rows = current.unionByName(recent, allowMissingColumns=True)
    key = Window.partitionBy("trip_id", "side_number", "service_date", "event_time").orderBy(F.col("_current").desc())
    all_rows = (all_rows.withColumn("_rank_recent", F.row_number().over(key))
                .filter(F.col("_rank_recent") == 1).drop("_rank_recent")
                .withColumn("event_epoch", F.col("event_time").cast("long")))
    all_rows = add_motion_features(all_rows)

    if schedule is not None:
        # Feed/GTFS information is the same published timetable used for the live location.
        trip_info = (schedule.groupBy("feed_version", "trip_id", "service_date")
                     .agg(F.max("trip_last_sequence").alias("trip_last_sequence"),
                          F.first("direction_id").alias("direction_id")))
        all_rows = all_rows.join(trip_info, ["feed_version", "trip_id", "service_date"], "left")
        stops = schedule.select("feed_version", "trip_id", "stop_sequence", "stop_id",
                                "stop_lat", "stop_lon", "sched_seconds").dropDuplicates()
        visits = add_delay_change(detect_stop_visits(all_rows, stops))
        all_rows = attach_past_visit_context(
            all_rows, visits, confirm_lag_s=DEFAULT_CONFIRM_LAG_S
        )
    else:
        for name in ("last_delay_s", "last_delay_age_s", "delay_change_s",
                     "last_stop_sequence", "trip_progress", "trip_last_sequence", "direction_id"):
            all_rows = all_rows.withColumn(name, F.lit(None).cast("double"))
    current_only = all_rows.filter(F.col("_current") == 1)
    current_only = add_lookup_keys(add_time_features(
        current_only.withColumn("event_time_utc", F.col("event_time"))))

    # Calculate the cells once from the original, already-matched GPS frame.
    # Never derive them from an environment-enriched DataFrame: each successive
    # nearest-station broadcast would otherwise re-execute all previous joins.
    lookup_cells = frame.select(
        F.floor(F.col("lat") / LOOKUP_CELL_DEG).cast("int").alias("lk_y"),
        F.floor(F.col("lon") / LOOKUP_CELL_DEG).cast("int").alias("lk_x"),
    ).distinct()

    # Temperature and air-quality measurements are stored independently from GPS
    # and may be missing in a micro-batch; model_contract encodes this explicitly.
    environment_hours = _hour_keys(first - 60, last)
    weather = (_read_recent(spark, "weather_by_hour", environment_hours)
               .select("station_id", "lat", "lon",
                       F.col("event_time").alias("event_time_utc"),
                       F.col("temp_air").alias("temp_pow"),
                       F.col("temp_road").alias("temp_naw"),
                       F.col("humidity").alias("wilg_pow"),
                       F.col("wind_speed").alias("pred_wiatru"),
                       F.col("wind_dir").alias("kier_wiatru"),
                       F.col("precip_intensity").alias("int_opadu")))
    air = (_read_recent(spark, "air_by_hour", environment_hours)
           .select("station_id", "param_code", "lat", "lon", "value",
                   F.col("event_time").alias("event_time_utc")))
    weather_enriched = join_weather(
        spark, current_only, weather, lookup_cells=lookup_cells
    )
    return (join_air(
        spark, weather_enriched, air, DEFAULT_AIR_PARAMS, lookup_cells=lookup_cells
    ).drop("_current", "lk_y", "lk_x", "minute", "event_epoch", "event_time_utc"))
