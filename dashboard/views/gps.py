"""GPS Vehicles view."""
from __future__ import annotations

import streamlit as st

import charts
import config
import transforms
from views import common

COLOR_OPTIONS = ["Route", "Near-stop deviation", "Predicted delay"]
COLUMNS = {"time_local": "Time (Warsaw)", "side_number": "Vehicle", "trip_id": "Trip",
           "route_short_name": "Route", "near_stop_deviation_s": "Near-stop dev. (s)",
           "predicted_delay_s": "Predicted delay (s)", "prediction_status": "Status",
           "model_version": "Model", "stop_id": "Stop", "lat": "Lat", "lon": "Lon"}


def table_config(columns: dict[str, str]) -> dict:
    cfg = {}
    for src, label in columns.items():
        if src in ("near_stop_deviation_s", "predicted_delay_s"):
            cfg[label] = st.column_config.NumberColumn(label, format="%.0f")
        elif src in ("lat", "lon"):
            cfg[label] = st.column_config.NumberColumn(label, format="%.5f")
    return cfg


def render() -> None:
    keys = ("gps_window", "gps_vtype", "gps_routes", "gps_color", "gps_heading")
    common.persist(*keys)
    common.init("gps_window", config.DASH_LIVE_WINDOW_MIN)
    common.init("gps_vtype", "All")
    common.init("gps_routes", [])
    common.init("gps_color", "Route")
    common.init("gps_heading", False)

    c1, c2, c3, c4 = st.columns([1, 1.3, 2.4, 1.3])
    window = c1.selectbox("Window", common.window_options(), key="gps_window", format_func=lambda m: f"{m} min")
    res, snap = common.gps_snapshot(window)
    common.window_notice(res)
    if snap.empty:
        st.info("No GPS positions are available in Cassandra for this window. Check Spark Streaming, "
                "checkpoints and the gps topic.")
        return

    if "vehicle_kind" in snap:
        vtype = c2.segmented_control("Vehicle type", ["All", "Bus", "Tram"], key="gps_vtype") or "All"
        snap = transforms.filter_vehicle_type(snap, vtype)
    else:
        c2.caption("Vehicle type filter hidden: the route_type column is absent.")
    options = sorted(snap["route_short_name"].dropna().unique(), key=transforms.natural_key) \
        if "route_short_name" in snap else []
    common.sanitize_multi("gps_routes", options)
    routes = c3.multiselect("Route", options, key="gps_routes", placeholder="All routes")
    color_by = c4.selectbox("Colour by", COLOR_OPTIONS, key="gps_color")
    if routes:
        snap = snap[snap["route_short_name"].isin(routes)]
    if snap.empty:
        st.warning("No vehicles match the current filters.")
        return

    near = snap["near_min"] if "near_min" in snap else None
    a, b, c, d = st.columns(4)
    a.metric("Vehicles", len(snap))
    b.metric("Latest observation (Warsaw)", transforms.format_local(snap["event_time"].max()))
    c.metric("Near a stop", int(snap["near_stop_deviation_s"].notna().sum()) if near is not None else 0)
    d.metric("Mean near-stop deviation (min)", f"{near.mean():.1f}" if near is not None and near.notna().any() else "—")

    common.status_banners(snap)

    map_df, dropped = transforms.vehicle_map_frame(snap)
    heading = False
    if "bearing" in snap and snap["bearing"].notna().any():
        heading = st.checkbox("Show heading", key="gps_heading")
    if map_df.empty:
        st.info("No vehicle has a valid position.")
    else:
        st.pydeck_chart(charts.vehicle_deck(map_df, color_by, heading), width="stretch")
    if dropped:
        st.caption(f"{dropped} vehicles without lat/lon are not shown on the map.")

    shown = {k: v for k, v in COLUMNS.items() if k in snap.columns}
    table = snap.sort_values("event_time", ascending=False)
    total = len(table)
    view = table[list(shown)].rename(columns=shown)
    st.dataframe(view.head(1000), width="stretch", hide_index=True, column_config=table_config(shown))
    if total > 1000:
        st.caption(f"Showing 1000 of {total}.")
    common.csv_button(view, "gps_vehicles.csv", "gps_csv")

    st.caption(f"Window: last {res.effective_minutes:.0f} min (effective). GPS is intentionally delayed by "
               "about 15 minutes by the simulator. 'Near-stop deviation' is a spatial/time approximation "
               "relative to GTFS, NOT a confirmed stop departure and NOT an ML prediction. Missing values "
               "are expected when GTFS cannot match.")
