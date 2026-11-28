"""Shared numeric feature contract for historical training and online inference.

No future target or label-derived value is permitted in FEATURE_COLUMNS.
All absent source values are explicitly encoded; do not silently replace missing
weather with a valid observation without setting weather_missing / air_missing.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, functions as F

FEATURE_VERSION = 2
TARGET = "target_delay_s"
HORIZON_S = 600
AIR_PARAMS = ("PM10", "PM2.5", "NO2")
FEATURE_COLUMNS = (
    "lat", "lon", "hour_local", "day_of_week", "is_weekend", "is_rush_hour",
    "route_type", "direction_id", "route_code", "trip_last_sequence",
    "speed_kmh", "speed_avg_5min_kmh",
    "last_delay_s", "last_delay_age_s", "delay_change_s",
    "last_stop_sequence", "trip_progress", "last_delay_known",
    "temp_air", "temp_road", "humidity", "wind_speed", "wind_dir_sin",
    "wind_dir_cos", "precip_intensity", "is_raining",
    "weather_station_dist_m", "weather_missing",
    "air_pm10", "air_pm10_dist_m", "air_pm2_5", "air_pm2_5_dist_m",
    "air_no2", "air_no2_dist_m", "air_missing",
)
VECTOR_COLUMNS = tuple(f"_model_{name}" for name in FEATURE_COLUMNS)

DEFAULTS = {name: 0.0 for name in FEATURE_COLUMNS}
DEFAULTS.update({
    "route_type": -1.0, "direction_id": -1.0, "route_code": -1.0,
    "last_stop_sequence": -1.0, "trip_last_sequence": -1.0,
    "last_delay_age_s": -1.0, "weather_station_dist_m": -1.0,
    "air_pm10_dist_m": -1.0, "air_pm2_5_dist_m": -1.0,
    "air_no2_dist_m": -1.0, "humidity": 50.0,
    "weather_missing": 1.0, "air_missing": 1.0,
})


def prepare_features(frame: DataFrame) -> DataFrame:
    """The same conversion is called by train_model and online inference."""
    df = frame
    if "hour_local" not in df.columns:
        time_column = "event_time_utc" if "event_time_utc" in df.columns else "event_time"
        if time_column not in df.columns:
            raise ValueError("Missing event_time or event_time_utc")
        local = F.from_utc_timestamp(F.col(time_column), "Europe/Warsaw")
        dow = (F.dayofweek(local) + 5) % 7
        hour = F.hour(local)
        df = (df.withColumn("hour_local", hour)
              .withColumn("day_of_week", dow)
              .withColumn("is_weekend", dow >= 5)
              .withColumn("is_rush_hour", (dow < 5) &
                          (hour.between(7, 9) | hour.between(15, 18))))
    # A stable, bounded route identifier (not fitted to mutable daily vocabularies).
    if "route_code" not in df.columns:
        route = F.col("route_short_name") if "route_short_name" in df.columns else F.lit(None)
        df = df.withColumn("route_code", F.when(route.isNotNull(),
                          F.pmod(F.xxhash64(route.cast("string")), F.lit(1024)).cast("double")))
    if "last_delay_known" not in df.columns:
        df = df.withColumn("last_delay_known", F.col("last_delay_s").isNotNull()
                           if "last_delay_s" in df.columns else F.lit(False))
    for column, output in zip(FEATURE_COLUMNS, VECTOR_COLUMNS):
        raw = (F.col(column) if column in df.columns else F.lit(None)).cast("double")
        numeric = F.when(raw.between(-1e9, 1e9), raw)
        df = df.withColumn(output, F.coalesce(numeric, F.lit(DEFAULTS[column])).cast("double"))
    return df
