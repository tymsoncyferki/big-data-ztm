"""Read-only ZTM serving dashboard backed by Cassandra (no HDFS scans)."""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pandas as pd
import streamlit as st
from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement

WARSAW = ZoneInfo("Europe/Warsaw")
SHARDS = int(os.getenv("STREAM_SHARDS", "8"))
HOST = os.getenv("CASSANDRA_HOST", "cassandra")
PORT = int(os.getenv("CASSANDRA_PORT", "9042"))
TABLES = {"gps": "gps_by_hour", "weather": "weather_by_hour", "air": "air_by_hour"}

st.set_page_config(page_title="Warsaw ZTM | Live transport", page_icon="🚌", layout="wide")


@st.cache_resource(show_spinner=False)
def cassandra_session():
    cluster = Cluster([HOST], port=PORT, connect_timeout=10)
    session = cluster.connect("ztm")
    session.default_timeout = 15
    return session


@st.cache_data(ttl=20, show_spinner=False)
def recent_rows(dataset: str, hours: int = 2, limit_per_shard: int = 500) -> pd.DataFrame:
    if dataset not in TABLES:
        raise ValueError("Unknown dataset")
    sess = cassandra_session()
    now = datetime.now(timezone.utc)
    # Compare the event time, not the container's ingestion/processing time.
    buckets = [(now - timedelta(hours=i)).strftime("%Y-%m-%d-%H") for i in range(hours + 1)]
    result = []
    for bucket in dict.fromkeys(buckets):
        for shard in range(SHARDS):
            stmt = SimpleStatement(
                f"SELECT * FROM {TABLES[dataset]} WHERE hour_bucket=%s AND shard=%s "
                f"LIMIT {int(limit_per_shard)}",
                fetch_size=limit_per_shard,
            )
            result.extend(dict(row._asdict()) for row in sess.execute(stmt, (bucket, shard)))
    return pd.DataFrame(result)


@st.cache_data(ttl=120, show_spinner=False)
def daily_history(days: int = 7) -> pd.DataFrame:
    sess = cassandra_session()
    result = []
    for i in range(days):
        day = (datetime.now(WARSAW).date() - timedelta(days=i)).isoformat()
        stmt = SimpleStatement(
            "SELECT service_date,route_short_name,visits,mean_delay_s,median_delay_s,late_share "
            "FROM route_daily_delays WHERE service_date=%s"
        )
        result.extend(dict(row._asdict()) for row in sess.execute(stmt, (day,)))
    return pd.DataFrame(result)


def most_recent(frame: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    if frame.empty:
        return frame
    return frame.sort_values("event_time", ascending=False).drop_duplicates(subset=keys)


def local_time(value) -> str:
    if value is None or pd.isna(value):
        return "—"
    dt = pd.Timestamp(value)
    if dt.tzinfo is None:
        dt = dt.tz_localize("UTC")
    return dt.tz_convert(WARSAW).strftime("%Y-%m-%d %H:%M:%S")


def gps_page():
    positions = recent_rows("gps", limit_per_shard=1600)
    if positions.empty:
        st.info("No GPS positions are available in Cassandra. Check Spark Streaming, checkpoints, and the gps topic.")
        return
    positions = most_recent(positions, ["side_number"])
    window = pd.Timestamp.now(tz="UTC") - pd.Timedelta(minutes=60)
    positions = positions[pd.to_datetime(positions["event_time"], utc=True) >= window]
    if positions.empty:
        st.warning("Cassandra contains data, but no GPS positions from the last hour.")
        return

    route_options = sorted(x for x in positions.get("route_short_name", pd.Series(dtype=str)).dropna().unique())
    route = st.selectbox("Route", ["All"] + route_options)
    if route != "All":
        positions = positions[positions["route_short_name"] == route]
    a, b, c = st.columns(3)
    a.metric("Vehicles", len(positions))
    b.metric("Latest observation (Warsaw)", local_time(positions["event_time"].max()))
    c.metric("Near a stop", int(positions["near_stop_deviation_s"].notna().sum()))
    if "prediction_status" in positions.columns:
        modes = set(positions["prediction_status"].dropna().tolist())
        if "mock" in modes:
            st.warning("MOCK MODEL: some results come from a model trained "
                       "on SYNTHETIC data. These are not actual delay predictions.")
        if "trained" in modes or "trained_partial" in modes:
            st.info("Results from a model trained on historical data. "
                    "Quality depends on validation and data freshness.")
    st.map(positions[["lat", "lon"]].dropna())
    shown = [c for c in ["event_time", "side_number", "trip_id", "route_short_name",
                          "near_stop_deviation_s", "predicted_delay_s", "prediction_status", "model_version",
                          "stop_id", "lat", "lon"] if c in positions.columns]
    st.dataframe(positions[shown].sort_values("event_time", ascending=False).head(200),
                 use_container_width=True, hide_index=True)
    st.caption("GPS is intentionally delayed ~15 minutes by the simulator. 'Near-stop deviation' "
               "is a spatial/time approximation relative to GTFS, NOT a confirmed stop "
               "departure or a predicted ML delay. Missing values are expected when GTFS cannot match.")


def predictions_page():
    positions = recent_rows("gps", limit_per_shard=1600)
    if positions.empty:
        st.info("No GPS data is available in Cassandra yet.")
        return
    positions = most_recent(positions, ["side_number"])
    window = pd.Timestamp.now(tz="UTC") - pd.Timedelta(minutes=60)
    positions = positions[pd.to_datetime(positions["event_time"], utc=True) >= window]
    if positions.empty:
        st.warning("No GPS positions from the last hour are available.")
        return
    if "predicted_delay_s" not in positions.columns:
        st.info("Prediction columns are missing. Rerun cassandra-init "
                "to apply the schema migration.")
        return
    predicted = positions[positions["predicted_delay_s"].notna()].copy()
    if predicted.empty:
        st.info("No active model or predictions are available. Run "
                "scripts/train-model.sh --mode mock --activate (test) or --mode real.")
        st.dataframe(positions[[c for c in ["side_number", "event_time", "prediction_status"]
                                    if c in positions.columns]].head(30), hide_index=True)
        return
    modes = set(predicted["prediction_status"].dropna().tolist())
    if "mock" in modes:
        st.warning("MOCK: model trained on synthetic labels. "
                   "These numbers demonstrate the pipeline only; they are not traffic predictions.")
    elif "trained" in modes or "trained_partial" in modes:
        st.info("Model trained on the real ml_dataset. "
                "Prediction targets the delay at the first stop at least 10 minutes later.")
    st.metric("Vehicles with predictions", len(predicted))
    st.metric("Median predicted delay (s)", f"{predicted['predicted_delay_s'].median():.0f}")
    shown = [c for c in ["event_time", "side_number", "route_short_name", "trip_id",
                         "predicted_delay_s", "prediction_horizon_s", "prediction_status",
                         "model_version"] if c in predicted.columns]
    st.dataframe(predicted[shown].sort_values("event_time", ascending=False).head(200),
                 use_container_width=True, hide_index=True)
    st.caption("model_version and prediction_status identify the source of each prediction. "
               "near_stop_deviation_s is a different metric, not an ML prediction.")


def environment_page():
    weather = most_recent(recent_rows("weather", limit_per_shard=200), ["station_id"])
    air = most_recent(recent_rows("air", limit_per_shard=400), ["station_id", "param_code"])
    st.subheader("Weather stations")
    if weather.empty:
        st.info("No weather data from Kafka is available.")
    else:
        st.metric("Weather stations", len(weather))
        st.dataframe(weather[[c for c in ["station_name", "event_time", "temp_air", "humidity",
                                             "wind_speed", "precip_intensity"] if c in weather.columns]],
                     use_container_width=True, hide_index=True)
    st.subheader("Air quality")
    if air.empty:
        st.info("No air-quality data from Kafka is available.")
    else:
        parameter = st.selectbox("Pollutant", sorted(air["param_code"].dropna().unique()))
        subset = air[air["param_code"] == parameter]
        st.dataframe(subset[[c for c in ["station_name", "event_time", "param_code", "value", "unit"]
                                   if c in subset.columns]], use_container_width=True, hide_index=True)


def history_page():
    history = daily_history()
    if history.empty:
        st.info("No historical statistics are available. Generate stop_visits in HDFS first, "
                "then run scripts/load-history.sh.")
        return
    date_options = sorted(history["service_date"].unique(), reverse=True)
    day = st.selectbox("GTFS service date", date_options)
    frame = history[history["service_date"] == day].sort_values("visits", ascending=False)
    a, b = st.columns(2)
    a.metric("Stop visits", int(frame["visits"].sum()))
    b.metric("Routes", len(frame))
    st.bar_chart(frame.head(30).set_index("route_short_name")["mean_delay_s"],
                 x_label="Route", y_label="Mean delay (s)")
    st.dataframe(frame, use_container_width=True, hide_index=True)


@st.fragment(run_every="30s")
def live_gps():
    gps_page()


@st.fragment(run_every="30s")
def live_environment():
    environment_page()


st.title("Warsaw ZTM — Lambda Architecture")
st.caption("Spark Structured Streaming → Apache Cassandra → Streamlit")
st.caption("Each prediction indicates the model status: mock / trained / unavailable.")

if st.button("Refresh data"):
    st.cache_data.clear()

try:
    tabs = st.tabs(["GPS Vehicles", "ML Predictions", "Weather & Air Quality", "Delay History"])
    with tabs[0]:
        live_gps()
    with tabs[1]:
        predictions_page()
    with tabs[2]:
        live_environment()
    with tabs[3]:
        history_page()
except Exception as exc:
    st.error("Could not read data from Cassandra. Check the container and table schemas.")
    st.exception(exc)
