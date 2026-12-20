"""Delay History view."""
from __future__ import annotations

import numpy as np
import pandas as pd
import streamlit as st

import charts
import config
import data
import transforms
from views import common

CITY_REQ = ("service_date", "visits", "mean_delay_s", "on_time_share", "late_share", "very_late_share")
ROUTE_REQ = ("route_short_name", "visits", "mean_delay_s")
STOP_REQ = ("stop_id", "visits", "mean_delay_s")
VEHICLE_HELP = ("Applies to the Routes ranking. City aggregates (Overview, Daily trend) combine bus and tram, "
                "and stop statistics have no vehicle split.")
KEYS = ("hist_range", "hist_vtype", "hist_min_visits", "hist_topn", "hist_order", "hist_metric",
        "hist_weather", "hist_route", "hist_stop_search", "hist_radius")
TABLE_NUM = {"mean_delay_min": "Mean delay (min)", "on_time_share": "On time %", "late_share": "Late %",
             "very_late_share": "Very late %", "visits": "Visits"}


def _csv_name(s: str) -> str:
    return s.lower().replace(" ", "_") + ".csv"


# ---- controls --------------------------------------------------------------
def controls(city: pd.DataFrame):
    dmin, dmax = city["service_date"].min().date(), city["service_date"].max().date()
    rng = st.session_state.get("hist_range")
    if not (isinstance(rng, (tuple, list)) and len(rng) == 2 and dmin <= rng[0] <= rng[1] <= dmax):
        st.session_state["hist_range"] = (dmin, dmax)
    common.init("hist_vtype", "All")
    common.init("hist_min_visits", config.MIN_VISITS_DEFAULT)
    common.init("hist_topn", config.TOP_N_OPTIONS[0])
    common.init("hist_order", "Worst")
    c1, c2, c3, c4, c5 = st.columns([1.6, 1.3, 2, 1, 1.2])
    picked = c1.date_input("Date range", min_value=dmin, max_value=dmax, key="hist_range")
    start, end = (picked if isinstance(picked, (tuple, list)) and len(picked) == 2 else (dmin, dmax))
    vtype = c2.segmented_control("Vehicle type", ["All", "Bus", "Tram"], key="hist_vtype", help=VEHICLE_HELP) or "All"
    min_visits = c3.slider("Minimum visits", 0, config.MIN_VISITS_MAX, step=100, key="hist_min_visits")
    topn = c4.selectbox("Top N", config.TOP_N_OPTIONS, key="hist_topn")
    order = c5.segmented_control("Order", ["Worst", "Best"], key="hist_order") or "Worst"
    return pd.Timestamp(start), pd.Timestamp(end), vtype, min_visits, topn, order


# ---- overview --------------------------------------------------------------
def overview(city, start, end):
    k = transforms.weighted_kpis(city, start, end)
    if not k["has_data"]:
        st.info("No stop visits in the selected date range.")
        return
    prev = transforms.previous_period(start, end, city["service_date"].min())
    kp = transforms.weighted_kpis(city, *prev) if prev else None
    st.caption(f"Period: {start:%Y-%m-%d} - {end:%Y-%m-%d}. City aggregates combine bus and tram "
               "(the vehicle filter does not apply here).")
    specs = [("Mean delay", "mean_delay_min", "{:.2f} min", " min", "inverse"),
             ("Early (< -1 min)", "early", "{:.1f} %", " pp", "off"),
             ("On time", "on_time", "{:.1f} %", " pp", "normal"),
             ("Late (> 3 min)", "late", "{:.1f} %", " pp", "inverse"),
             ("Very late (> 10 min)", "very_late", "{:.1f} %", " pp", "inverse"),
             ("Stop visits", "visits", "{:,}", "", "off")]
    for col, (label, key, fmt, unit, mode) in zip(st.columns(len(specs)), specs):
        value = fmt.format(int(k[key]) if key == "visits" else k[key]).replace(",", " ")
        delta = None
        if kp and kp["has_data"]:
            diff = k[key] - kp[key]
            delta = f"{diff:+,.0f}".replace(",", " ") if key == "visits" else f"{diff:+.2f}{unit}"
        col.metric(label, value, delta=delta, delta_color=mode)
    if prev is None:
        st.caption("No previous equal-length period fits inside the data, so no deltas are shown.")
    st.altair_chart(charts.composition_chart({
        "Early": k["early"], "On time": k["on_time"], "Late 3-10 min": k["late_only"],
        "Very late > 10 min": k["very_late"]}), width="stretch")
    st.caption("Early + on time + late = 100 %. 'Late 3-10 min' and 'Very late > 10 min' are mutually exclusive.")


# ---- daily trend -----------------------------------------------------------
WEATHER = {"Precipitation share (%)": "precip_share", "Mean air temperature (°C)": "temp_air_mean",
           "Min road temperature (°C)": "temp_road_min"}
METRICS = {"Mean delay (min)": "mean_delay_min", "Late share (%)": "late_share", "Visits": "visits"}


def daily_frame(df: pd.DataFrame, ycol: str, incomplete: pd.Series | None = None) -> pd.DataFrame:
    d = df.copy().sort_values("service_date")
    d["day"] = pd.to_datetime(d["service_date"])
    d["weekday"] = d["day"].dt.day_name()
    d["is_weekend"] = d["day"].dt.dayofweek >= 5
    inc = incomplete if incomplete is not None else (d["incomplete"].fillna(False).astype(bool)
                                                     if "incomplete" in d else pd.Series(False, index=d.index))
    d["data"] = np.where(inc, "incomplete day", "complete day")
    d["y"] = d[ycol]
    if "visits" not in d:
        d["visits"] = 0
    return d


def trend_tab(city, start, end):
    common.init("hist_metric", "Mean delay (min)")
    common.init("hist_weather", "None")
    c1, c2 = st.columns(2)
    metric = c1.selectbox("Main line", list(METRICS), key="hist_metric")
    choice = c2.selectbox("Weather overlay", ["None"] + list(WEATHER), key="hist_weather")
    period = city[(city["service_date"] >= start) & (city["service_date"] <= end)]
    if period.empty:
        st.info("No days in the selected date range.")
        return
    d = daily_frame(transforms.to_minutes(period), METRICS[metric])
    wtitle = None
    if choice != "None":
        col = WEATHER[choice]
        if col not in d:
            st.info(f"The column {col} is not available in city_daily_delays.")
        else:
            w = pd.to_numeric(d[col], errors="coerce")
            d["w"] = w * 100 if col == "precip_share" and w.max() <= 1.0 else w
            wtitle = choice
    years = sorted({d["day"].dt.year.min(), d["day"].dt.year.max()})
    xtitle = "Service date " + "-".join(str(y) for y in years)
    st.altair_chart(charts.trend_chart(d, metric, xtitle, wtitle), width="stretch")
    if wtitle:
        ok = d[(d["data"] == "complete day") & (~d["is_weekend"])]
        r, n = transforms.pearson(ok["mean_delay_min"], ok["w"])
        st.caption("Pearson r (mean delay vs. " + choice + "), complete weekdays only: "
                   + (f"{r:.2f}" if r == r else "n/a") + f" (n = {n}). Descriptive only, not causal.")
    st.caption("Incomplete day = gaps in data collection (less than 85 % of normal visits); values are less "
               "reliable and are not connected by the line. Shaded bands are weekends. The weather overlay "
               "is the dashed orange line on the right axis.")


# ---- rankings --------------------------------------------------------------
def ranking_block(df, label_col, y_title, table_cols, name, topn, by_vehicle, table_df=None):
    if df.empty:
        st.info("No rows pass the current filters.")
        return
    top = df.head(topn).copy()
    full = top[label_col].astype(str)
    top["label_full"] = full
    top["label_short"] = transforms.unique_short_labels(full, 28)
    tooltip = [alt_tip for alt_tip in ["label_full", "vehicle_kind", "mean_delay_min", "on_time_share",
                                       "late_share", "very_late_share", "visits"] if alt_tip in top.columns]
    st.altair_chart(charts.ranking_chart(top, "label_full", "label_short", tooltip, by_vehicle, y_title),
                    width="stretch")
    table_df = df if table_df is None else table_df
    with st.expander(f"Show all ({len(table_df)})"):
        cols = [c for c in table_cols if c in table_df.columns]
        st.dataframe(table_df[cols], hide_index=True, width="stretch")
        common.csv_button(table_df[cols], _csv_name(name), f"csv_{name}")


def routes_tab(routes, min_visits, vtype, topn, order):
    df = routes[routes["visits"] >= min_visits]
    df = transforms.filter_vehicle_type(df, vtype)
    if df.empty:
        st.info("No routes pass the current filters.")
        return
    df = transforms.to_minutes(df)
    df["vehicle_kind"] = df["vehicle"].map(transforms.vehicle_kind) if "vehicle" in df else "Unknown"
    dup = df["route_short_name"].duplicated(keep=False)
    df["route_label"] = np.where(dup, df["route_short_name"] + " [" + df["vehicle_kind"] + "]", df["route_short_name"])
    worst = df.sort_values("mean_delay_min", ascending=False)["route_label"].iloc[0]
    df = df.sort_values("mean_delay_min", ascending=(order == "Best"))
    st.subheader("Most delayed routes" if order == "Worst" else "Least delayed routes")
    ranking_block(df, "route_label", "Route", ["route_short_name", "vehicle", "mean_delay_min", "on_time_share",
                                              "late_share", "very_late_share", "visits"], "routes", topn, True)

    st.subheader("Hour profile")
    options = sorted(df["route_short_name"].unique(), key=transforms.natural_key)
    common.sanitize_single("hist_route", options)
    worst_route = df[df["route_label"] == worst]["route_short_name"].iloc[0]
    common.init("hist_route", worst_route)
    route = st.selectbox("Route", options, key="hist_route")
    hours = data.route_hours(route)
    if not transforms.has_columns(hours, "is_weekend", "hour_local", "mean_delay_s") or hours.empty:
        st.info("No hour profile for this route.")
    else:
        h = hours.copy()
        h["day_type"] = np.where(h["is_weekend"], "weekend", "weekday")
        h = h.drop_duplicates(["day_type", "hour_local"])
        grid = pd.MultiIndex.from_product([["weekday", "weekend"], range(24)],
                                          names=["day_type", "hour_local"]).to_frame(index=False)
        h = grid.merge(transforms.to_minutes(h).drop(columns=["is_weekend", "route_short_name"], errors="ignore"),
                       on=["day_type", "hour_local"], how="left")
        st.altair_chart(charts.hour_profile_chart(h), width="stretch")
        st.caption("Hours without data stay empty; the line is not interpolated.")

    st.subheader("Route daily trend")
    daily = data.route_daily(route)
    if not transforms.has_columns(daily, "service_date", "mean_delay_s") or daily.empty:
        st.info("No daily data for this route.")
        return
    daily = transforms.to_minutes(daily).drop_duplicates("service_date")
    city = data.city_daily_delays()
    inc = None
    if transforms.has_columns(city, "service_date", "incomplete"):
        flags = city.set_index("service_date")["incomplete"].fillna(False).astype(bool)
        inc = daily["service_date"].map(flags).fillna(False).astype(bool)
    d = daily_frame(daily, "mean_delay_min", inc)
    st.altair_chart(charts.trend_chart(d, "Mean delay (min)"), width="stretch")


def stops_tab(stops, min_visits, topn, order):
    df = stops[stops["visits"] >= min_visits]
    if df.empty:
        st.info("No stops pass the current filters.")
        return
    df = transforms.to_minutes(df)
    df["stop_name"] = df["stop_name"].fillna("?") if "stop_name" in df else "?"
    df["stop"] = df["stop_name"] + " (" + df["stop_id"].astype(str) + ")"
    df = df.sort_values("mean_delay_min", ascending=(order == "Best"))
    common.init("hist_stop_search", "")
    query = st.text_input("Search stop (name or id)", key="hist_stop_search").strip().lower()
    searched = df
    if query:
        hit = df["stop_name"].str.lower().str.contains(query, regex=False) | df["stop_id"].astype(str).str.lower().str.contains(query, regex=False)
        searched = df[hit]
    st.subheader("Most delayed stops" if order == "Worst" else "Least delayed stops")
    ranking_block(df, "stop", "Stop", ["stop_id", "stop_name", "mean_delay_min", "on_time_share",
                                       "late_share", "very_late_share", "visits"], "stops", topn, False,
                  table_df=searched)

    st.subheader("Map of stops")
    if not transforms.has_columns(searched, "lat", "lon"):
        st.info("Stop coordinates are not available.")
        return
    mp = searched.copy()
    for c in ("lat", "lon"):
        mp[c] = pd.to_numeric(mp[c], errors="coerce")
    mp = mp.dropna(subset=["lat", "lon"])
    dropped = len(searched) - len(mp)
    if mp.empty:
        st.info("No stops with coordinates match.")
        return
    scale = st.checkbox("Scale radius by visits", key="hist_radius")
    center, zoom = None, None
    if len(mp) == 1:
        center, zoom = (float(mp["lat"].iloc[0]), float(mp["lon"].iloc[0])), 14
    st.pydeck_chart(charts.stops_deck(mp, scale, center, zoom), width="stretch")
    chips = " ".join(
        f"<span style='display:inline-block;margin-right:14px'><span style='display:inline-block;width:12px;"
        f"height:12px;border-radius:50%;background:{hex_};margin-right:5px;vertical-align:middle'></span>{label}</span>"
        for _u, label, hex_ in config.DELAY_BANDS)
    st.markdown(chips, unsafe_allow_html=True)
    st.caption("Mean delay per stop. Colours are always accompanied by values in the tooltip."
               + (f" {dropped} stops without lat/lon are not shown." if dropped else ""))


# ---- entry -----------------------------------------------------------------
def render() -> None:
    common.persist(*KEYS)
    city, routes, stops = data.city_daily_delays(), data.route_delays(), data.stop_delays()
    if city.empty or routes.empty or stops.empty:
        st.info("No historical statistics are available. Generate stop_visits in HDFS first, "
                "then run scripts/load-history.sh.")
        return
    if not (transforms.has_columns(city, *CITY_REQ) and transforms.has_columns(routes, *ROUTE_REQ)
            and transforms.has_columns(stops, *STOP_REQ)):
        st.info("The historical tables use a legacy schema (missing required columns). "
                "Rerun cassandra-init and scripts/load-history.sh.")
        return
    period = "period unknown"
    if transforms.has_columns(routes, "period_start", "period_end"):
        period = f"{routes['period_start'].iloc[0]} - {routes['period_end'].iloc[0]}"
    st.caption(f"Statistics from stop visits detected by the batch layer. Period: {period}; rankings include only "
               "routes and stops with at least the selected minimum of visits. On time = delay from -1 to 3 min, "
               "late = more than 3 min, very late = more than 10 min (a subset of late), early = less than -1 min.")
    start, end, vtype, min_visits, topn, order = controls(city)
    tabs = st.tabs(["Overview", "Daily trend", "Routes", "Stops"])
    with tabs[0]:
        overview(city, start, end)
    with tabs[1]:
        trend_tab(city, start, end)
    with tabs[2]:
        routes_tab(routes, min_visits, vtype, topn, order)
    with tabs[3]:
        stops_tab(stops, min_visits, topn, order)
