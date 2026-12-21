"""Shared UI helpers for the views."""
from __future__ import annotations

from datetime import datetime

import pandas as pd
import streamlit as st

import config
import data
import transforms

BANNER_ORDER = ("error", "mock", "unavailable", "disabled", "trained_partial", "trained")


def persist(*keys: str) -> None:
    """Widget state is dropped when a widget is not rendered; copying it keeps it across views."""
    for k in keys:
        if k in st.session_state:
            st.session_state[k] = st.session_state[k]


def init(key: str, value) -> None:
    st.session_state.setdefault(key, value)


def sanitize_multi(key: str, options) -> None:
    if key in st.session_state:
        st.session_state[key] = [v for v in st.session_state[key] if v in options]


def sanitize_single(key: str, options) -> None:
    if key in st.session_state and st.session_state[key] not in options:
        del st.session_state[key]


def window_options() -> list[int]:
    return sorted({15, 30, 60, config.DASH_LIVE_WINDOW_MIN})


def csv_button(df: pd.DataFrame, filename: str, key: str, label: str = "Download CSV") -> None:
    st.download_button(label, df.to_csv(index=False).encode("utf-8"), file_name=filename,
                       mime="text/csv", key=key)


def window_notice(res: "data.LiveResult", label: str = "") -> None:
    """Honest window (FR-DATA-3/4): never claim more than was read."""
    if res.truncated:
        st.warning(f"Data truncated{label}: rows were capped at {res.max_rows_per_shard:,} per shard; "
                   f"showing about {res.effective_minutes:.0f} minutes instead of {res.requested_minutes:.0f}.")
    if res.filtered_in_pandas:
        st.caption("event_time is not the first clustering column of this table; the window was filtered in pandas.")


def gps_snapshot(window_min: int):
    """Latest row per vehicle inside the window. Shared by GPS and Predictions views."""
    res = data.recent_rows("gps", window_min, config.DASH_MAX_ROWS_PER_SHARD)
    if res.frame.empty:
        return res, res.frame
    latest = transforms.most_recent(res.frame, ["side_number"])
    latest = latest[latest["event_time"] >= pd.Timestamp(res.window_start)]
    latest = transforms.add_live_columns(latest)
    remember_status(latest)
    return res, latest


def remember_status(snap: pd.DataFrame) -> None:
    if snap.empty:
        return
    mv = snap["model_version"].dropna() if "model_version" in snap else pd.Series(dtype=str)
    st.session_state["live_status"] = {
        "latest": snap["event_time"].max(),
        "model_version": mv.mode().iloc[0] if not mv.empty else None,
        "counts": transforms.status_counts(snap) if "prediction_status" in snap else None,
    }


def status_banners(snap: pd.DataFrame) -> None:
    """One banner per status present, by severity, plus a compact count line (FR-GPS-4)."""
    if snap is None or snap.empty or "prediction_status" not in snap.columns:
        return
    counts = transforms.status_counts(snap)
    msgs = {
        "error": (st.error, f"Inference failed for {counts['error']} vehicles; predictions missing."),
        "mock": (st.warning, "MOCK MODEL: some results come from a model trained on SYNTHETIC data. "
                             "These are not real delay predictions."),
        "unavailable": (st.info, f"No active model for {counts['unavailable']} vehicles."),
        "disabled": (st.info, "Prediction is disabled in the streaming job."),
        "trained_partial": (st.info, "Model trained on partial history; quality depends on validation "
                                     "and data freshness."),
        "trained": (st.info, "Model trained on historical data."),
    }
    for status in BANNER_ORDER:
        if counts[status]:
            fn, text = msgs[status]
            fn(text)
    # line = " · ".join(f"{s} {counts[s]}" for s in config.ALL_PREDICTION_STATUSES)
    # if counts["other"]:
    #     line += f" · other {counts['other']}"
    # st.caption(line)


def stamp_refresh() -> None:
    st.caption(f"Last refreshed at {datetime.now(config.WARSAW_TZ):%H:%M:%S} (Warsaw)")
