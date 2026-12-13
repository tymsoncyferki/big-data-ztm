"""Read-only ZTM serving dashboard backed by Cassandra (no HDFS scans)."""
from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import altair as alt
import pandas as pd
import streamlit as st
from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement

WARSAW = ZoneInfo("Europe/Warsaw")
SHARDS = int(os.getenv("STREAM_SHARDS", "8"))
HOST = os.getenv("CASSANDRA_HOST", "cassandra")
PORT = int(os.getenv("CASSANDRA_PORT", "9042"))
TABLES = {"gps": "gps_by_hour", "weather": "weather_by_hour", "air": "air_by_hour"}
TOP_N = 10  # rows shown in the ranking charts
MIN_VISITS = 2000  # same as in the batch EDA, skips rare routes and stops (night buses etc.)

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


@st.cache_data(ttl=600, show_spinner=False)
def history_table(table: str) -> pd.DataFrame:
    """Whole history table, they are small (at most a few thousand rows)."""
    rows = cassandra_session().execute(SimpleStatement(f"SELECT * FROM {table}", fetch_size=5000))
    return pd.DataFrame([dict(row._asdict()) for row in rows])


@st.cache_data(ttl=600, show_spinner=False)
def route_hours(route: str) -> pd.DataFrame:
    rows = cassandra_session().execute(
        "SELECT is_weekend, hour_local, mean_delay_s FROM route_hour_delays WHERE route_short_name=%s", (route,))
    return pd.DataFrame([dict(row._asdict()) for row in rows])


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


def to_minutes(frame: pd.DataFrame) -> pd.DataFrame:
    frame = frame.copy()
    frame["mean_delay_min"] = (frame["mean_delay_s"] / 60).round(2)
    for col in ["on_time_share", "late_share", "very_late_share"]:
        if col in frame.columns:
            frame[col] = (frame[col] * 100).round(1)
    return frame


def ranking(frame: pd.DataFrame, column: str, columns: list[str], label: str | None = None):
    """Top TOP_N as a bar chart, the whole ranking in an expander."""
    if label is None:
        label = column
    frame = frame.sort_values("mean_delay_min", ascending=False)
    top = frame.head(TOP_N)
    # bigger labels, labelLimit=0 so long stop names are not cut
    chart = alt.Chart(top).mark_bar().encode(
        x=alt.X("mean_delay_min:Q", title="Mean delay (min)"),
        y=alt.Y(f"{column}:N", sort="-x", title=label,
                axis=alt.Axis(labelFontSize=15, labelLimit=0, labelOverlap=False, titleFontSize=14)),
        tooltip=[column, "mean_delay_min", "visits"],
    ).properties(height=alt.Step(40))  # 40 px per bar, so every label fits
    st.altair_chart(chart)
    with st.expander(f"Show all ({len(frame)})"):
        st.dataframe(frame[columns], hide_index=True)


def kpi_section(city: pd.DataFrame, start: str, end: str):
    period = city[(city["service_date"] >= start) & (city["service_date"] <= end)]
    visits = period["visits"].sum()

    def weighted(col: str) -> float:
        return (period[col] * period["visits"]).sum() / visits

    st.caption(f"Period: {start} - {end}")
    a, b, c, d, e = st.columns(5)
    a.metric("Mean delay", f"{weighted('mean_delay_s') / 60:.2f} min")
    b.metric("On time (-1 to 3 min)", f"{weighted('on_time_share') * 100:.1f} %")
    c.metric("Late (3-10 min)", f"{weighted('late_share') * 100:.1f} %")
    d.metric("Very late (> 10 min)", f"{weighted('very_late_share') * 100:.1f} %")
    e.metric("Stop visits", f"{int(visits):,}".replace(",", " "))


def trend_section(city: pd.DataFrame):
    city = to_minutes(city).sort_values("service_date")
    city["day"] = pd.to_datetime(city["service_date"])
    city["data"] = city["incomplete"].map({True: "incomplete day", False: "complete day"})
    weather = {"Precipitation share": "precip_share", "Mean air temperature (°C)": "temp_air_mean",
               "Min road temperature (°C)": "temp_road_min"}
    choice = st.selectbox("Weather", ["None"] + list(weather), key="history_weather")

    line = alt.Chart(city).mark_line(color="gray").encode(
        x=alt.X("day:T", title="Service date"), y=alt.Y("mean_delay_min:Q", title="Mean delay (min)"))
    points = alt.Chart(city).mark_circle(size=70).encode(
        x="day:T", y="mean_delay_min:Q",
        color=alt.Color("data:N", title=None,
                        scale=alt.Scale(domain=["complete day", "incomplete day"], range=["#1f77b4", "#d62728"])),
        tooltip=["service_date", "mean_delay_min", "visits", "data"])
    chart = line + points
    if choice != "None":
        # weather on the same chart with its own y axis on the right
        weather_line = alt.Chart(city).mark_line(color="#ff7f0e", strokeDash=[5, 3]).encode(
            x="day:T",
            y=alt.Y(f"{weather[choice]}:Q", title=choice, axis=alt.Axis(titleColor="#ff7f0e")))
        chart = alt.layer(chart, weather_line).resolve_scale(y="independent")
    st.altair_chart(chart)
    st.caption("Incomplete day = gaps in the data collection (less than 85% of normal visits), "
               "its values are less reliable. Weather (if selected) is the dashed orange line, right axis.")


def routes_section(routes: pd.DataFrame):
    routes = to_minutes(routes[routes["visits"] >= MIN_VISITS])
    st.subheader("Most delayed routes")
    ranking(routes, "route_short_name", ["route_short_name", "vehicle", "mean_delay_min", "on_time_share",
                                         "late_share", "very_late_share", "visits"], "Route Name")

    st.subheader("Hour profile")
    route = st.selectbox("Route", sorted(routes["route_short_name"], key=lambda r: (len(r), r)),
                         key="history_route")
    hours = route_hours(route)
    if hours.empty:
        st.info("No hour profile for this route.")
        return
    hours["day"] = hours["is_weekend"].map({True: "weekend", False: "weekday"})
    hours["mean_delay_min"] = hours["mean_delay_s"] / 60
    profile = hours.pivot(index="hour_local", columns="day", values="mean_delay_min").reindex(range(24))
    st.line_chart(profile, x_label="Hour (Warsaw time)", y_label="Mean delay (min)")


def stops_section(stops: pd.DataFrame):
    stops = to_minutes(stops[stops["visits"] >= MIN_VISITS])
    st.subheader("Most delayed stops")
    stops["stop"] = stops["stop_name"].fillna("?") + " (" + stops["stop_id"] + ")"
    ranking(stops, "stop", ["stop_id", "stop_name", "mean_delay_min", "on_time_share",
                            "late_share", "very_late_share", "visits"], "Stop Name")

    st.subheader("Map of stops")
    stops = stops.dropna(subset=["lat", "lon"])
    stops["color"] = "#2ca02c"
    stops.loc[stops["mean_delay_min"] > 2, "color"] = "#ffbf00"
    stops.loc[stops["mean_delay_min"] > 5, "color"] = "#d62728"
    st.map(stops, latitude="lat", longitude="lon", color="color", size=40)
    st.caption("Mean delay: green up to 3 min, yellow 3-5 min, red over 5 min.")


def history_page():
    city = history_table("city_daily_delays")
    routes = history_table("route_delays")
    stops = history_table("stop_delays")
    if city.empty or routes.empty or stops.empty:
        st.info("No historical statistics are available. Generate stop_visits in HDFS first, "
                "then run scripts/load-history.sh.")
        return
    start, end = routes["period_start"].iloc[0], routes["period_end"].iloc[0]
    st.caption(f"Statistics from stop visits detected by the batch layer. Rankings and the hour profile: "
               f"{start} - {end}, only routes and stops with at least {MIN_VISITS} visits. "
               "On time = delay between -1 and 3 min.")
    sub = st.tabs(["Overview", "Daily trend", "Routes", "Stops"])
    with sub[0]:
        kpi_section(city, start, end)
    with sub[1]:
        trend_section(city)
    with sub[2]:
        routes_section(routes)
    with sub[3]:
        stops_section(stops)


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
