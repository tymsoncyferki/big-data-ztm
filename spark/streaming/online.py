"""Kafka -> Spark Structured Streaming -> Cassandra serving tables.

Three independent streaming queries, each with its own HDFS checkpoint. The GPS
query optionally adds a route label and an *approximate near-stop schedule deviation*
from today's / yesterday's schedule_stops. This is separate from the ML prediction and is NOT
an observed departure: those require the historical label construction; online features use the same detector on a rolling GPS window.

Cassandra rows have deterministic primary keys. If foreachBatch is retried after a
crash, upserts replace the same rows. Checkpoints track Kafka offsets independently.
"""
from __future__ import annotations

import logging
import os
import sys
import time
from datetime import date

from gps_history_cache import HISTORY_COLUMNS, RollingGpsHistory, utc_epoch

from pyspark import StorageLevel

from pyspark.sql import DataFrame, SparkSession, Window, functions as F, types as T

sys.path.insert(0, "/opt/project/spark/ml")
from ml_common import grid_x, grid_y, haversine_m, read_text  # noqa: E402
from inference import add_predictions  # noqa: E402
from online_features import HISTORY_MINUTES, enrich_online, read_recent_gps  # noqa: E402

LOG = logging.getLogger("ztm-online")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

HDFS = os.getenv("HDFS_BASE", "hdfs://namenode:8020").rstrip("/")
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:19092")
SHARDS = int(os.getenv("STREAM_SHARDS", "8"))
TRIGGER = os.getenv("STREAM_TRIGGER", "30 seconds")
STARTING_OFFSETS = os.getenv("STREAM_STARTING_OFFSETS", "earliest")
MAX_OFFSETS_PER_TRIGGER = int(os.getenv("STREAM_MAX_OFFSETS_PER_TRIGGER", "3000"))
WITH_SCHEDULE = os.getenv("ENABLE_SCHEDULE_LOOKUP", "true").lower() == "true"
# Single-driver cache (on by default). Cassandra is still used for cold start and fallback.
HISTORY_CACHE_ENABLED = os.getenv("ONLINE_HISTORY_CACHE", "true").lower() == "true"
HISTORY_CACHE_MAX_ROWS = int(os.getenv("ONLINE_HISTORY_CACHE_MAX_ROWS", "100000"))
HISTORY_CACHE_MAX_BATCH_ROWS = int(os.getenv("ONLINE_HISTORY_CACHE_MAX_BATCH_ROWS", "5000"))
HISTORY_CACHE = RollingGpsHistory(HISTORY_MINUTES, HISTORY_CACHE_MAX_ROWS) if HISTORY_CACHE_ENABLED else None
CHECKPOINT = f"{HDFS}/data/streaming/checkpoints"
SCHEDULE = f"{HDFS}/data/enriched/schedule_stops_active"

if SHARDS < 1 or SHARDS > 64:
    raise ValueError("STREAM_SHARDS must be between 1 and 64")
if MAX_OFFSETS_PER_TRIGGER < 1:
    raise ValueError("STREAM_MAX_OFFSETS_PER_TRIGGER must be positive")
if STARTING_OFFSETS not in ("earliest", "latest"):
    raise ValueError("STREAM_STARTING_OFFSETS must be earliest or latest")


def schema(fields):
    return T.StructType([T.StructField(n, t, True) for n, t in fields])


GPS = schema([
    ("id", T.StringType()), ("trip_id", T.StringType()),
    ("side_number", T.StringType()), ("service_date", T.StringType()),
    ("timestamp", T.StringType()), ("lat", T.DoubleType()),
    ("lon", T.DoubleType()), ("bearing", T.DoubleType()),
    ("ingested_at", T.StringType()),
])
WEATHER = schema([
    ("lokalizacja", T.StringType()), ("czas", T.StringType()),
    ("lat", T.DoubleType()), ("lon", T.DoubleType()),
    ("temp_pow", T.DoubleType()), ("temp_naw", T.DoubleType()),
    ("wilg_pow", T.DoubleType()), ("pred_wiatru", T.DoubleType()),
    ("kier_wiatru", T.DoubleType()), ("int_opadu", T.DoubleType()),
    ("ingested_at", T.StringType()),
])
AIR = schema([
    ("name", T.StringType()), ("lat", T.DoubleType()),
    ("lon", T.DoubleType()), ("param_code", T.StringType()),
    ("param_name", T.StringType()), ("value", T.DoubleType()),
    ("time", T.StringType()), ("unit", T.StringType()),
    ("ingested_at", T.StringType()),
])


def kafka_stream(spark: SparkSession, topic: str, message_schema: T.StructType) -> DataFrame:
    values = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", topic)
        .option("startingOffsets", STARTING_OFFSETS)
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .option("failOnDataLoss", "true")
        .load()
    )
    return (
        values.select(F.from_json(F.col("value").cast("string"), message_schema).alias("data"))
        .select("data.*")
    )


def valid_coords(frame: DataFrame) -> DataFrame:
    return frame.filter(
        F.col("lat").isNotNull() & F.col("lon").isNotNull()
        & ~F.isnan("lat") & ~F.isnan("lon")
        & F.col("lat").between(-90, 90) & F.col("lon").between(-180, 180)
    )


def partitioned(frame: DataFrame, key: str) -> DataFrame:
    return (
        frame.withColumn("hour_bucket", F.date_format("event_time", "yyyy-MM-dd-HH"))
        .withColumn("shard", F.pmod(F.xxhash64(F.col(key)), F.lit(SHARDS)).cast("int"))
    )


def gps_records(stream: DataFrame) -> DataFrame:
    df = (
        stream.select(
            F.trim("id").alias("record_id"),
            F.trim("trip_id").alias("trip_id"),
            F.trim("side_number").alias("side_number"),
            F.coalesce(
                F.date_format(F.to_date("service_date", "yyyyMMdd"), "yyyy-MM-dd"),
                F.date_format(F.to_date("service_date", "yyyy-MM-dd"), "yyyy-MM-dd"),
            ).alias("service_date"),
            F.to_timestamp("timestamp").alias("event_time"),
            "lat", "lon", "bearing",
        )
    )
    return valid_coords(df).filter(
        F.col("record_id").isNotNull() & (F.length("record_id") > 0)
        & F.col("trip_id").isNotNull() & (F.length("trip_id") > 0)
        & F.col("side_number").isNotNull() & (F.length("side_number") > 0)
        & F.col("service_date").isNotNull() & F.col("event_time").isNotNull()
    )


def weather_records(stream: DataFrame) -> DataFrame:
    frame = stream.select(
        F.trim("lokalizacja").alias("station_name"),
        F.to_utc_timestamp(F.to_timestamp("czas", "yyyy-MM-dd HH:mm:ss"), "Europe/Warsaw").alias("event_time"),
        "lat", "lon",
        F.col("temp_pow").alias("temp_air"),
        F.col("temp_naw").alias("temp_road"),
        F.col("wilg_pow").alias("humidity"),
        F.col("pred_wiatru").alias("wind_speed"),
        F.col("kier_wiatru").alias("wind_dir"),
        F.col("int_opadu").alias("precip_intensity"),
    )
    return valid_coords(frame).filter(
        F.col("station_name").isNotNull() & (F.length("station_name") > 0)
        & F.col("event_time").isNotNull()
    ).withColumn("station_id", F.sha2(F.lower("station_name"), 256))


def air_records(stream: DataFrame) -> DataFrame:
    frame = stream.select(
        F.trim("name").alias("station_name"),
        F.trim("param_code").alias("param_code"),
        F.to_utc_timestamp(F.to_timestamp("time", "yyyy-MM-dd HH:mm:ss"), "Europe/Warsaw").alias("event_time"),
        "lat", "lon", "value", "unit",
    )
    return valid_coords(frame).filter(
        F.col("station_name").isNotNull() & (F.length("station_name") > 0)
        & F.col("param_code").isNotNull() & (F.length("param_code") > 0)
        & F.col("event_time").isNotNull() & F.col("value").isNotNull()
        & ~F.isnan("value")
        & ((F.col("value") >= 0) | (F.col("param_code") == "T"))
    ).withColumn("station_id", F.sha2(F.lower("station_name"), 256))


def schedule_for(spark: SparkSession, days: list[str]) -> DataFrame | None:
    """Read immutable Parquet versions chosen by each date's active pointer."""
    if not WITH_SCHEDULE or not days:
        return None
    import json
    frames = []
    for day in days:
        pointer = read_text(spark, f"{SCHEDULE}/{day}.json")
        if pointer is None:
            LOG.warning("No published timetable for service date %s", day)
            continue
        metadata = json.loads(pointer)
        if metadata.get("service_date") != day or not metadata.get("path"):
            raise ValueError(f"Invalid timetable pointer for {day}")
        fields = (
            "trip_id", "route_short_name", "route_type", "direction_id", "feed_version",
            "stop_sequence", "stop_id", "stop_lat", "stop_lon", "cell_x", "cell_y",
            "sched_seconds", "sched_epoch", "trip_last_sequence",
        )
        frames.append(spark.read.parquet(metadata["path"]).select(*fields)
                      .withColumn("service_date", F.lit(day)))
    if not frames:
        return None
    from functools import reduce
    return reduce(lambda a, b: a.unionByName(b), frames)


def enrich_gps(batch: DataFrame, lookup: DataFrame | None = None) -> DataFrame:
    """Optional GTFS reference lookup; deviation is only a *near-stop approximation*."""
    blank = (
        batch.withColumn("route_short_name", F.lit(None).cast("string"))
        .withColumn("route_type", F.lit(None).cast("int"))
        .withColumn("feed_version", F.lit(None).cast("string"))
        .withColumn("stop_id", F.lit(None).cast("string"))
        .withColumn("stop_distance_m", F.lit(None).cast("double"))
        .withColumn("near_stop_deviation_s", F.lit(None).cast("int"))
    )
    if not WITH_SCHEDULE:
        return blank

    if lookup is None:
        days = [r["service_date"] for r in batch.select("service_date").distinct().collect()]
        lookup = schedule_for(batch.sparkSession, days)
    if lookup is None:
        return blank
    # Route names are available for every matched trip, even when the GPS ping
    # is not close to a stop. Near-stop deviations have a stricter spatial join.
    routes = lookup.select(
        "service_date", "trip_id", "route_short_name", "route_type", "feed_version"
    ).dropDuplicates(["service_date", "trip_id"])
    src = batch.join(routes, ["service_date", "trip_id"], "left")
    src = src.withColumn("event_epoch", F.col("event_time").cast("long"))
    src = src.withColumn("cell_x", grid_x(F.col("lon"))).withColumn("cell_y", grid_y(F.col("lat")))
    joined = src.alias("g").join(
        lookup.select(
            "service_date", "trip_id", "stop_id", "stop_lat", "stop_lon", "cell_x", "cell_y", "sched_epoch"
        ).alias("s"),
        (F.col("g.trip_id") == F.col("s.trip_id"))
        & (F.col("g.service_date") == F.col("s.service_date"))
        & (F.abs(F.col("g.cell_x") - F.col("s.cell_x")) <= 1)
        & (F.abs(F.col("g.cell_y") - F.col("s.cell_y")) <= 1),
        "left",
    ).select(
        "g.*", F.col("s.stop_id").alias("stop_id"),
        F.col("s.stop_lat"), F.col("s.stop_lon"), F.col("s.sched_epoch"),
    )
    distance = haversine_m(F.col("lat"), F.col("lon"), F.col("stop_lat"), F.col("stop_lon"))
    joined = (
        joined.withColumn("_distance", distance)
        .withColumn("_delta", F.col("event_epoch") - F.col("sched_epoch"))
        .withColumn("_eligible", (F.col("_distance") <= 75.0) & (F.abs("_delta") <= 7200))
    )
    # Duplicate stop candidates from loops/directions: prefer a valid and closest stop.
    window = Window.partitionBy("record_id", "trip_id", "side_number", "event_time").orderBy(
        F.col("_eligible").desc_nulls_last(),
        F.col("_distance").asc_nulls_last(), F.abs("_delta").asc_nulls_last(),
    )
    return (
        joined.withColumn("_rank", F.row_number().over(window)).filter(F.col("_rank") == 1)
        .withColumn("stop_distance_m", F.when(F.col("_eligible"), F.col("_distance")))
        .withColumn("near_stop_deviation_s", F.when(F.col("_eligible"), F.col("_delta").cast("int")))
        .withColumn("stop_id", F.when(F.col("_eligible"), F.col("stop_id")))
        .drop("stop_lat", "stop_lon", "sched_epoch", "cell_x", "cell_y",
              "event_epoch", "_distance", "_delta", "_eligible", "_rank")
    )


def write_cassandra(data: DataFrame, table: str, columns: list[str]) -> None:
    (
        data.select(*columns).write.format("org.apache.spark.sql.cassandra")
        .options(keyspace="ztm", table=table)
        .mode("append").save()
    )


def gps_sink(batch: DataFrame, batch_id: int) -> None:
    """Materialize expensive boundaries once, keeping intermediates off heap.

    foreachBatch performs several actions (count, service-date discovery,
    context features and Cassandra writes). Without persistence Spark replays
    the Kafka/GTFS lineage and nested joins for every action and broadcast.
    """
    t0 = time.monotonic()
    persisted: list[DataFrame] = []

    def on_disk(df: DataFrame) -> DataFrame:
        cached = df.persist(StorageLevel.DISK_ONLY)
        persisted.append(cached)
        return cached

    try:
        raw = on_disk(batch)
        raw_rows = raw.count()
        if raw_rows == 0:
            return
        # At most one position per vehicle/trip per 30-second bucket.
        bucket = F.floor(F.col("event_time").cast("long") / 30)
        window = Window.partitionBy("service_date", "side_number", "trip_id", bucket).orderBy(
            F.col("event_time").desc(), F.col("record_id").desc()
        )
        dedup = on_disk(
            raw.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn")
        )
        rows = dedup.count()
        LOG.info("GPS microbatch %s input=%s dedup=%s (%.1fs)",
                 batch_id, raw_rows, rows, time.monotonic() - t0)
        days = [r["service_date"] for r in dedup.select("service_date").distinct().collect()]
        schedule = schedule_for(batch.sparkSession, days)
        if schedule is not None:
            # keep only the trips from this microbatch, not the whole timetable of the day
            active_trips = dedup.select("service_date", "trip_id").distinct()
            schedule = on_disk(schedule.join(F.broadcast(active_trips), ["service_date", "trip_id"], "left_semi"))
        enriched_gps = on_disk(enrich_gps(dedup, schedule))
        enriched_gps.count()  # Materialize GTFS lookup before history/ML joins.
        LOG.info("GPS microbatch %s GTFS ready (%.1fs)", batch_id, time.monotonic() - t0)
        recent_override = None
        cache_current = None
        cache_last_epoch = None
        if HISTORY_CACHE is not None and rows <= HISTORY_CACHE_MAX_BATCH_ROWS:
            try:
                cache_start = time.monotonic()
                cache_current = [r.asDict() for r in enriched_gps.select(*HISTORY_COLUMNS).collect()]
                epochs = [utc_epoch(r["event_time"]) for r in cache_current]
                first_epoch, cache_last_epoch = min(epochs), max(epochs)
                if cache_last_epoch - first_epoch > 300:
                    # A batch spanning an unusual event-time gap needs a full read.
                    raise ValueError("GPS microbatch spans over five event-time minutes")
                if not HISTORY_CACHE.initialized:
                    restored = (read_recent_gps(batch.sparkSession, first_epoch, cache_last_epoch)
                                .limit(HISTORY_CACHE_MAX_ROWS + 1).collect())
                    HISTORY_CACHE.initialize(
                        (r.asDict() for r in restored), first_epoch, cache_last_epoch
                    )
                    LOG.info("GPS history cache warmed from Cassandra (%s rows)", len(restored))
                if not HISTORY_CACHE.covers(first_epoch, cache_last_epoch):
                    raise ValueError("Late GPS batch needs older Cassandra history")
                cached_rows = HISTORY_CACHE.snapshot(cache_current, first_epoch, cache_last_epoch)
                recent_override = batch.sparkSession.createDataFrame(
                    cached_rows, schema=enriched_gps.select(*HISTORY_COLUMNS).schema
                )
                LOG.info("GPS microbatch %s cached history=%s (%.1fs)",
                         batch_id, len(cached_rows), time.monotonic() - cache_start)
            except Exception as exc:
                # Fall back to the original full Cassandra read for this batch.
                # Restarting from a checkpoint will warm this state again.
                LOG.warning("GPS history cache fallback for batch %s: %s", batch_id, exc)
                HISTORY_CACHE.reset()
                recent_override, cache_current = None, None
        elif HISTORY_CACHE is not None:
            # Never collect a backlog-sized Kafka microbatch into Python memory.
            LOG.info("GPS microbatch %s too large for history cache (%s records)", batch_id, rows)
            HISTORY_CACHE.reset()
        features = on_disk(enrich_online(enriched_gps, schedule, recent_override=recent_override))
        features.count()  # Materialize expensive history/environment joins only once.
        LOG.info("GPS microbatch %s features ready (%.1fs)", batch_id, time.monotonic() - t0)
        enriched = partitioned(add_predictions(features), "side_number")
        write_cassandra(enriched, "gps_by_hour", [
            "hour_bucket", "shard", "event_time", "trip_id", "side_number", "record_id",
            "service_date", "lat", "lon", "bearing", "route_short_name", "route_type", "stop_id",
            "stop_distance_m", "near_stop_deviation_s", "feed_version",
            "predicted_delay_s", "prediction_status", "model_version", "prediction_horizon_s",
        ])
        if cache_current is not None:
            try:
                HISTORY_CACHE.commit(cache_current, cache_last_epoch)
            except Exception:
                # Cassandra is committed already: never fail/replay because of
                # a disposable in-memory acceleration cache.
                LOG.exception("GPS history cache update failed; resetting cache")
                HISTORY_CACHE.reset()
        LOG.info("GPS microbatch %s committed (%.1fs)", batch_id, time.monotonic() - t0)
    finally:
        for df in reversed(persisted):
            df.unpersist(blocking=True)


def weather_sink(batch: DataFrame, batch_id: int) -> None:
    if batch.rdd.isEmpty():
        return
    dedup = batch.dropDuplicates(["station_id", "event_time"])
    write_cassandra(partitioned(dedup, "station_id"), "weather_by_hour", [
        "hour_bucket", "shard", "event_time", "station_id", "station_name", "lat", "lon",
        "temp_air", "temp_road", "humidity", "wind_speed", "wind_dir", "precip_intensity",
    ])
    LOG.info("Weather microbatch %s committed", batch_id)


def air_sink(batch: DataFrame, batch_id: int) -> None:
    if batch.rdd.isEmpty():
        return
    dedup = batch.dropDuplicates(["station_id", "param_code", "event_time"])
    write_cassandra(partitioned(dedup, "station_id"), "air_by_hour", [
        "hour_bucket", "shard", "event_time", "station_id", "param_code", "station_name",
        "lat", "lon", "value", "unit",
    ])
    LOG.info("Air microbatch %s committed", batch_id)


def start_query(data: DataFrame, topic: str, sink):
    return (
        data.writeStream.queryName(f"ztm_{topic}").outputMode("append")
        .foreachBatch(sink)
        .option("checkpointLocation", f"{CHECKPOINT}/{topic}")
        .trigger(processingTime=TRIGGER)
        .start()
    )


def main() -> None:
    spark = SparkSession.builder.appName("ztm-online-serving").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    spark.conf.set("spark.cassandra.connection.host", os.getenv("CASSANDRA_HOST", "cassandra"))
    try:
        gps = gps_records(kafka_stream(spark, "gps", GPS))
        weather = weather_records(kafka_stream(spark, "weather", WEATHER))
        air = air_records(kafka_stream(spark, "air_quality", AIR))
        queries = [
            start_query(gps, "gps", gps_sink),
            start_query(weather, "weather", weather_sink),
            start_query(air, "air_quality", air_sink),
        ]
        LOG.info("Started %s streams, checkpoints=%s, Kafka=%s", len(queries), CHECKPOINT, KAFKA)
        spark.streams.awaitAnyTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
