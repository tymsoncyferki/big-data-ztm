"""Constants and environment configuration (spec section 3)."""
from __future__ import annotations

import os
from zoneinfo import ZoneInfo


def _int_env(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, default))
    except (TypeError, ValueError):
        return default


# ---- constants -------------------------------------------------------------
WARSAW_TZ = ZoneInfo("Europe/Warsaw")
WARSAW_CENTER = (52.2297, 21.0122)
DEFAULT_ZOOM = 10.5
TOP_N_OPTIONS = (10, 20, 50)
MIN_VISITS_DEFAULT = 2000
MIN_VISITS_MAX = 10000
ALL_PREDICTION_STATUSES = ("trained", "trained_partial", "mock", "unavailable", "disabled", "error")

# ---- environment -----------------------------------------------------------
CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra")
CASSANDRA_PORT = _int_env("CASSANDRA_PORT", 9042)
KEYSPACE = "ztm"
STREAM_SHARDS = _int_env("STREAM_SHARDS", 8)
DASH_MAX_ROWS_PER_SHARD = _int_env("DASH_MAX_ROWS_PER_SHARD", 20000)
DASH_REFRESH_SECONDS = _int_env("DASH_REFRESH_SECONDS", 30)
# ONLINE_HISTORY_MINUTES (if set) overrides DASH_LIVE_WINDOW_MIN, see FR-OPS-3.
DASH_LIVE_WINDOW_MIN = _int_env(
    "ONLINE_HISTORY_MINUTES" if os.getenv("ONLINE_HISTORY_MINUTES") else "DASH_LIVE_WINDOW_MIN", 30)
ENV_WINDOW_MIN = 120

# ---- connection behaviour --------------------------------------------------
CONNECT_ATTEMPTS = 3
CONNECT_BACKOFF_S = 2
REQUEST_TIMEOUT_S = 15
CONCURRENCY = 16

# ---- data contract (spec section 12) ---------------------------------------
LIVE_TABLES = {"gps": "gps_by_hour", "weather": "weather_by_hour", "air": "air_by_hour"}
LIVE_COLUMNS = {
    "gps": ["event_time", "side_number", "trip_id", "route_short_name", "route_type", "lat", "lon",
            "bearing", "stop_id", "near_stop_deviation_s", "predicted_delay_s",
            "prediction_horizon_s", "prediction_status", "model_version"],
    "weather": ["event_time", "station_id", "station_name", "lat", "lon", "temp_air", "temp_road",
                "humidity", "wind_speed", "wind_dir", "precip_intensity"],
    "air": ["event_time", "station_id", "station_name", "lat", "lon", "param_code", "value", "unit"],
}
HISTORY_COLUMNS = {
    "city_daily_delays": ["service_date", "visits", "incomplete", "mean_delay_s", "on_time_share",
                          "late_share", "very_late_share", "temp_air_mean", "temp_road_min",
                          "precip_share"],
    "route_delays": ["route_short_name", "vehicle", "visits", "mean_delay_s", "on_time_share",
                     "late_share", "very_late_share", "period_start", "period_end"],
    "stop_delays": ["stop_id", "stop_name", "lat", "lon", "visits", "mean_delay_s", "on_time_share",
                    "late_share", "very_late_share"],
    "route_hour_delays": ["route_short_name", "is_weekend", "hour_local", "mean_delay_s", "visits",
                          "on_time_share", "late_share", "very_late_share"],
    "route_daily_delays": ["service_date", "route_short_name", "vehicle", "visits", "mean_delay_s",
                           "on_time_share", "late_share", "very_late_share"],
}

# ---- colours (colour-blind safe, shared) -----------------------------------
BUS_COLOR = "#1f77b4"
TRAM_COLOR = "#e377c2"
UNKNOWN_COLOR = "#7f7f7f"
# (upper bound in minutes, label, hex)
DELAY_BANDS = [(2.0, "up to 2 min", "#2b83ba"), (5.0, "2-5 min", "#fdae61"), (float("inf"), "over 5 min", "#d7191c")]
COMPOSITION_COLORS = {"Early": "#abdda4", "On time": "#2b83ba", "Late 3-10 min": "#fdae61",
                      "Very late > 10 min": "#d7191c"}

# ---- weather ----------------------------------------------------------------
# Precipitation at these stations uses station-specific thresholds and is known to be biased.
# Mirrors the idea of spark/ml/ml_common.py (open question 5: constants are NOT duplicated).
BIASED_PRECIP_STATIONS = ("Torwar", "Płochocińska", "Siekierkowska")
# Units: fill in only after confirming them with the producer (spec FR-ENV-2).
WEATHER_UNITS = {"temp_air": "°C", "temp_road": "°C", "humidity": "%"}
