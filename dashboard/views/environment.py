"""Weather & Air Quality view."""
from __future__ import annotations

import pandas as pd
import streamlit as st

import charts
import config
import data
import transforms
from views import common

WEATHER_COLUMNS = {"station_name": "Station", "time_local": "Time (Warsaw)", "temp_air": "Air temp",
                   "temp_road": "Road temp", "humidity": "Humidity", "wind_speed": "Wind speed",
                   "wind_dir": "Wind dir", "precip_intensity": "Precipitation"}


def _label(col: str, name: str) -> str:
    unit = config.WEATHER_UNITS.get(col)
    return f"{name} ({unit})" if unit else name


def _is_biased(name) -> bool:
    n = str(name).lower()
    return any(b.lower() in n for b in config.BIASED_PRECIP_STATIONS)


def _station_deck(df: pd.DataFrame, value_col: str, tooltip: str, palette: str = "plasma"):
    d = df.copy()
    d["lat"] = pd.to_numeric(d["lat"], errors="coerce")
    d["lon"] = pd.to_numeric(d["lon"], errors="coerce")
    d = d.dropna(subset=["lat", "lon"]).copy()
    dropped = len(df) - len(d)
    if d.empty:
        return None, dropped
    d["color"] = charts.sequential_colors(d[value_col], palette)
    d["radius"] = 250
    center = (float(d["lat"].mean()), float(d["lon"].mean()))
    cols = [c for c in d.columns if c not in ("event_time",)]
    return charts.points_deck(d[cols], tooltip, center=center, zoom=9.5), dropped


def weather_section(res: "data.LiveResult") -> None:
    st.subheader("Weather stations")
    common.window_notice(res, " (weather)")
    if res.frame.empty:
        st.info("No weather data from Kafka is available.")
        return
    latest = transforms.add_live_columns(transforms.most_recent(res.frame, ["station_id"]))
    num = lambda c: pd.to_numeric(latest[c], errors="coerce") if c in latest else pd.Series(dtype=float)
    temp, precip, wind = num("temp_air"), num("precip_intensity"), num("wind_speed")
    cols = st.columns(6)
    cols[0].metric("Stations reporting", len(latest))
    cols[1].metric("Mean air temp", f"{temp.mean():.1f}" if temp.notna().any() else "—")
    cols[2].metric("Min air temp", f"{temp.min():.1f}" if temp.notna().any() else "—")
    cols[3].metric("Max air temp", f"{temp.max():.1f}" if temp.notna().any() else "—")
    cols[4].metric("With precipitation", int((precip > 0).sum()))
    cols[5].metric("Mean wind speed", f"{wind.mean():.1f}" if wind.notna().any() else "—")

    if {"lat", "lon", "temp_air"} <= set(latest.columns):
        m = latest.copy()
        for c in ("temp_air", "temp_road", "humidity", "wind_speed", "wind_dir", "precip_intensity"):
            m[c + "_txt"] = transforms.fmt_series(m, c)
        m["station_name"] = m["station_name"].fillna("?").astype(str)
        tip = ("<b>{station_name}</b><br/>Air: {temp_air_txt}<br/>Road: {temp_road_txt}<br/>"
               "Humidity: {humidity_txt}<br/>Wind: {wind_speed_txt} ({wind_dir_txt})<br/>"
               "Precipitation: {precip_intensity_txt}<br/>Time (Warsaw): {time_local}")
        deck, dropped = _station_deck(m, "temp_air", tip)
        if deck:
            st.pydeck_chart(deck, width="stretch", height=380)
        if dropped:
            st.caption(f"{dropped} stations without lat/lon are not shown on the map.")

    shown = {k: v for k, v in WEATHER_COLUMNS.items() if k in latest.columns}
    table = latest[list(shown)].copy()
    if "station_name" in table:
        table["station_name"] = [f"{n} *" if _is_biased(n) else n for n in table["station_name"]]
    table = table.rename(columns={k: _label(k, v) for k, v in shown.items()})
    st.dataframe(table, width="stretch", hide_index=True)
    st.caption("* Precipitation at Torwar, Płochocińska and Siekierkowska uses station-specific thresholds "
               "and is known to be biased.")

    if "temp_air" in res.frame:
        hist = res.frame.copy()
        hist["time"] = transforms.to_warsaw(hist["event_time"])
        hist["temp_air"] = pd.to_numeric(hist["temp_air"], errors="coerce")
        names = sorted(hist["station_name"].dropna().unique()) if "station_name" in hist else []
        station = st.selectbox("Temperature trend", ["All stations (average)"] + names, key="env_station")
        if station.startswith("All"):
            series = hist.set_index("time")["temp_air"].resample("5min").mean().dropna().reset_index()
        else:
            series = hist[hist["station_name"] == station][["time", "temp_air"]].dropna().sort_values("time")
        if series.empty:
            st.info("No temperature readings for this selection.")
        else:
            st.altair_chart(charts.line_trend(series, "time", "temp_air", "Air temperature (°C)"), width="stretch")


def air_section(res: "data.LiveResult") -> None:
    st.subheader("Air quality")
    common.window_notice(res, " (air)")
    if res.frame.empty or "param_code" not in res.frame:
        st.info("No air-quality data from Kafka is available.")
        return
    frame = res.frame
    params = sorted(frame["param_code"].dropna().unique())
    if not params:
        st.info("No air-quality data from Kafka is available.")
        return
    common.sanitize_single("env_param", params)
    if "env_param" not in st.session_state:
        st.session_state["env_param"] = "PM10" if "PM10" in params else params[0]
    param = st.selectbox("Pollutant", params, key="env_param")
    sub = frame[frame["param_code"] == param].copy()
    sub["value"] = pd.to_numeric(sub["value"], errors="coerce")
    latest = transforms.add_live_columns(transforms.most_recent(sub, ["station_id"]))
    unit = latest["unit"].dropna().iloc[0] if "unit" in latest and latest["unit"].notna().any() else ""
    a, b, c = st.columns(3)
    a.metric("Stations reporting", len(latest))
    b.metric(f"Mean value {unit}".strip(), f"{latest['value'].mean():.1f}" if latest["value"].notna().any() else "—")
    c.metric(f"Max value {unit}".strip(), f"{latest['value'].max():.1f}" if latest["value"].notna().any() else "—")

    if {"lat", "lon"} <= set(latest.columns):
        m = latest.copy()
        m["value_txt"] = transforms.fmt_series(m, "value", "{:.1f}")
        m["unit"] = m["unit"].fillna("").astype(str) if "unit" in m else ""
        m["station_name"] = m["station_name"].fillna("?").astype(str)
        m["param_code"] = m["param_code"].astype(str)
        tip = "<b>{station_name}</b><br/>{param_code}: {value_txt} {unit}<br/>Time (Warsaw): {time_local}"
        deck, dropped = _station_deck(m, "value", tip, "viridis")
        if deck:
            st.pydeck_chart(deck, width="stretch", height=380)
        if dropped:
            st.caption(f"{dropped} stations without lat/lon are not shown on the map.")

    shown = {"station_name": "Station", "time_local": "Time (Warsaw)", "param_code": "Parameter",
             "value": f"Value ({unit})" if unit else "Value", "unit": "Unit"}
    shown = {k: v for k, v in shown.items() if k in latest.columns}
    st.dataframe(latest[list(shown)].rename(columns=shown), width="stretch", hide_index=True)

    top = latest.sort_values("value", ascending=False).head(8)["station_id"]
    trend = sub[sub["station_id"].isin(top)].copy()
    trend["time"] = transforms.to_warsaw(trend["event_time"])
    trend = trend.dropna(subset=["value"]).sort_values("time")
    if not trend.empty:
        st.caption("Trend: top 8 stations by latest value.")
        st.altair_chart(charts.line_trend(trend, "time", "value", f"{param} {unit}".strip(),
                                          color="station_name"), width="stretch")
    st.caption("No health-threshold colouring is applied; values are shown in their original unit.")


def render() -> None:
    common.persist("env_station", "env_param")
    weather = data.recent_rows("weather", config.ENV_WINDOW_MIN, config.DASH_MAX_ROWS_PER_SHARD)
    air = data.recent_rows("air", config.ENV_WINDOW_MIN, config.DASH_MAX_ROWS_PER_SHARD)
    weather_section(weather)
    air_section(air)
