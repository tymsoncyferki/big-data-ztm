"""ML Predictions view (shares the cached GPS snapshot)."""
from __future__ import annotations

import streamlit as st

import charts
import config
import transforms
from views import common
from views.gps import table_config

ALERT_COLUMNS = {"time_local": "Time (Warsaw)", "route_short_name": "Route", "side_number": "Vehicle",
                 "pred_min": "Predicted delay (min)", "horizon_min": "Horizon (min)",
                 "prediction_status": "Status", "model_version": "Model"}


def _set_threshold(value: int) -> None:
    st.session_state["pred_threshold"] = value


def render() -> None:
    keys = ("pred_routes", "pred_vtype", "pred_status", "pred_threshold")
    common.persist(*keys)
    window = st.session_state.get("gps_window", config.DASH_LIVE_WINDOW_MIN)
    res, snap = common.gps_snapshot(window)
    common.window_notice(res)
    if snap.empty:
        st.info("No GPS data is available in Cassandra yet.")
        return
    if "predicted_delay_s" not in snap.columns:
        st.info("Prediction columns are missing. Rerun cassandra-init to apply the schema migration.")
        return

    common.status_banners(snap)  # unfiltered: the mock warning is never hidden by a filter
    predicted = snap[snap["predicted_delay_s"].notna()]
    if predicted.empty:
        st.info("No active model or predictions are available. Run "
                "`scripts/train-model.sh --mode mock --activate` (test) or `--mode real`.")
        sample = [c for c in ("side_number", "time_local", "prediction_status") if c in snap.columns]
        st.dataframe(snap[sample].head(30), hide_index=True, width="stretch")
        return

    present = set(predicted["prediction_status"].dropna()) if "prediction_status" in predicted else set()
    real = present & {"trained", "trained_partial"}
    default_status = sorted(present - {"mock"} if real else present)
    status_options = list(config.ALL_PREDICTION_STATUSES) + sorted(present - set(config.ALL_PREDICTION_STATUSES))
    common.init("pred_status", default_status)
    common.init("pred_vtype", "All")
    common.init("pred_routes", [])
    common.init("pred_threshold", 5)
    common.sanitize_multi("pred_status", status_options)

    f1, f2, f3 = st.columns([2, 1.2, 2])
    route_options = sorted(predicted["route_short_name"].dropna().unique(), key=transforms.natural_key)
    common.sanitize_multi("pred_routes", route_options)
    routes = f1.multiselect("Route", route_options, key="pred_routes", placeholder="All routes")
    vtype = "All"
    if "vehicle_kind" in predicted:
        vtype = f2.segmented_control("Vehicle type", ["All", "Bus", "Tram"], key="pred_vtype") or "All"
    statuses = f3.multiselect("Status", status_options, key="pred_status")
    t1, t2, t3 = st.columns([4, 1, 1])
    threshold = t1.slider("Alert threshold (min)", 1, 20, key="pred_threshold")
    t2.button("5 min", on_click=_set_threshold, args=(5,))
    t3.button("10 min", on_click=_set_threshold, args=(10,))

    df = predicted
    if routes:
        df = df[df["route_short_name"].isin(routes)]
    df = transforms.filter_vehicle_type(df, vtype)
    if "prediction_status" in df:
        df = df[df["prediction_status"].isin(statuses)]
    if df.empty:
        st.warning("No predictions match the current filters.")
        return

    a, b, c, d = st.columns(4)
    a.metric("Vehicles with predictions", len(df))
    b.metric("Median predicted delay (min)", f"{df['pred_min'].median():.1f}")
    c.metric("90th percentile (min)", f"{df['pred_min'].quantile(.9):.1f}")
    d.metric("Above alert threshold", f"{(df['pred_min'] >= threshold).mean() * 100:.1f} %")

    left, right = st.columns(2)
    with left:
        st.subheader("Distribution")
        st.altair_chart(charts.histogram(df, "pred_min", threshold, "Predicted delay (min)"), width="stretch")
    with right:
        st.subheader("Map")
        map_df, dropped = transforms.vehicle_map_frame(df)
        if not map_df.empty:
            st.pydeck_chart(charts.vehicle_deck(map_df, "Predicted delay"), width="stretch", height=300)
        if dropped:
            st.caption(f"{dropped} vehicles without lat/lon are not shown on the map.")

    both = df[df["near_min"].notna()] if "near_min" in df else df.iloc[0:0]
    if not both.empty:
        st.subheader("Near-stop deviation vs predicted delay")
        st.altair_chart(charts.scatter_with_identity(
            both, "near_min", "pred_min", "Near-stop deviation (min)", "Predicted delay (min)"), width="stretch")
        st.caption("These are two different metrics: the dashed line marks equality, not an expected relation.")

    st.subheader("High-delay alerts")
    alerts = df[df["pred_min"] >= threshold].sort_values("pred_min", ascending=False)
    if alerts.empty:
        st.info(f"No vehicles above {threshold} min.")
    else:
        cols = {k: v for k, v in ALERT_COLUMNS.items() if k in alerts.columns}
        table = alerts[list(cols)].rename(columns=cols).round({"Predicted delay (min)": 1, "Horizon (min)": 1})
        if "prediction_status" in alerts:
            table.insert(0, "Tag", alerts["prediction_status"].map(lambda s: "MOCK" if s == "mock" else "").values)
        st.dataframe(table, width="stretch", hide_index=True)
        common.csv_button(table, "delay_alerts.csv", "alerts_csv")

    caption = "model_version and prediction_status identify the source of each prediction."
    if present & {"trained", "trained_partial"}:
        caption += " The prediction targets the delay at the first stop at least 10 minutes ahead."
    st.caption(caption + " near_stop_deviation_s is a different metric, not an ML prediction.")
