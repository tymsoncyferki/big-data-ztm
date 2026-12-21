"""Warsaw ZTM serving dashboard (read-only): Spark Streaming -> Cassandra -> Streamlit."""
from __future__ import annotations

import traceback
from datetime import datetime, timezone

import pandas as pd
import streamlit as st

import config
import data
from views import environment, gps, history, predictions

st.set_page_config(page_title="Warsaw ZTM | Live transport", page_icon="🚌", layout="wide")

VIEWS = {"GPS Vehicles": gps.render, "ML Predictions": predictions.render,
         "Weather & Air Quality": environment.render, "Delay History": history.render}
LIVE = {"GPS Vehicles", "ML Predictions", "Weather & Air Quality"}


def run_view(name: str) -> None:
    """Error boundary: a friendly message, tracebacks only inside an expander."""
    try:
        VIEWS[name]()
    except Exception as exc:  # noqa: BLE001
        st.error("Could not read data from Cassandra.")
        if data.is_connection_error(exc):
            st.info("Check that the cassandra container is running and the ztm schema is initialised. "
                    "The page recovers on the next refresh.")
        with st.expander("Technical details"):
            st.code(traceback.format_exc())


@st.fragment(run_every=config.DASH_REFRESH_SECONDS)
def live_fragment(name: str) -> None:
    run_view(name)
    st.caption(f"Last refreshed at {datetime.now(config.WARSAW_TZ):%H:%M:%S} (Warsaw)")


@st.fragment(run_every=config.DASH_REFRESH_SECONDS)
def sidebar_status() -> None:
    """Freshness badge and model summary, fed by what the live views loaded."""
    info = st.session_state.get("live_status")
    if not info:
        st.caption("No live data loaded yet.")
        return
    age = (datetime.now(timezone.utc) - pd.Timestamp(info["latest"]).to_pydatetime()).total_seconds()
    text = f"{int(age // 60)} min {int(age % 60)} s old"
    st.caption("Newest GPS observation (Warsaw)")
    st.write(pd.Timestamp(info["latest"]).tz_convert(config.WARSAW_TZ).strftime("%Y-%m-%d %H:%M:%S"))
    st.badge(text, color="orange" if age > 20 * 60 else "green")
    if info.get("model_version"):
        st.caption(f"Active model_version: `{info['model_version']}`")
    # if info.get("counts"):
    #     c = info["counts"]
    #     st.caption(" · ".join(f"{s} {c[s]}" for s in config.ALL_PREDICTION_STATUSES))


# ---- navigation state (session + URL query parameter `view`) -----------------
names = list(VIEWS)
if "view" not in st.session_state:
    wanted = st.query_params.get("view")
    st.session_state["view"] = wanted if wanted in VIEWS else names[0]


def _sync_url() -> None:
    st.query_params["view"] = st.session_state["view"]


with st.sidebar:
    st.header("Warsaw ZTM")
    st.radio("View", names, key="view", on_change=_sync_url)
    if st.query_params.get("view") != st.session_state["view"]:
        _sync_url()
    sidebar_status()
    if st.button("Refresh live data", width="stretch"):
        data.clear_live_cache()
    if st.button("Refresh history", width="stretch"):
        data.clear_history_cache()
    with st.expander("Legend / help"):
        st.markdown(
            "- **Near-stop deviation**: approximate difference to the GTFS timetable, not an ML prediction.\n"
            "- **Model status**: trained / trained_partial / mock / unavailable / disabled / error.\n"
            "- **GPS delay**: the simulator intentionally delays positions by about 15 minutes.\n"
            "- **On time**: -1 to 3 min; **late**: over 3 min; **very late**: over 10 min.")

st.title("Warsaw Public Transport Monitoring")
# st.caption("Spark Structured Streaming → Apache Cassandra → Streamlit")

current = st.session_state["view"]
if current in LIVE:
    live_fragment(current)
else:
    run_view(current)
