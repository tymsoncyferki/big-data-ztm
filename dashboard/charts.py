"""Altair and pydeck builders. They return objects and make no st.* calls."""
from __future__ import annotations

import zlib

import altair as alt
import pandas as pd
import pydeck as pdk

import config
import transforms

VIRIDIS = [(0, (68, 1, 84)), (.25, (59, 82, 139)), (.5, (33, 145, 140)), (.75, (94, 201, 98)), (1, (253, 231, 37))]
PLASMA = [(0, (13, 8, 135)), (.25, (126, 3, 168)), (.5, (204, 71, 120)), (.75, (248, 149, 64)), (1, (240, 249, 33))]
CATEGORICAL = [(0, 114, 178), (230, 159, 0), (0, 158, 115), (204, 121, 167),
               (86, 180, 233), (213, 94, 0), (240, 228, 66), (120, 120, 120)]  # Okabe-Ito
GRAY = [150, 150, 150, 150]
AXIS = dict(labelFontSize=12, titleFontSize=13)


# ---- colours ---------------------------------------------------------------
def _lerp(t: float, stops) -> list[int]:
    t = min(1.0, max(0.0, t))
    for (t0, c0), (t1, c1) in zip(stops, stops[1:]):
        if t <= t1:
            f = (t - t0) / (t1 - t0)
            return [round(a + (b - a) * f) for a, b in zip(c0, c1)]
    return list(stops[-1][1])


def sequential_colors(values, palette: str = "viridis", alpha: int = 210) -> list[list[int]]:
    stops = VIRIDIS if palette == "viridis" else PLASMA
    s = pd.to_numeric(pd.Series(list(values)), errors="coerce")
    valid = s.dropna()
    if valid.empty:
        return [GRAY] * len(s)
    lo, hi = float(valid.quantile(.02)), float(valid.quantile(.98))
    if hi <= lo:
        hi = lo + 1
    return [GRAY if pd.isna(v) else _lerp((v - lo) / (hi - lo), stops) + [alpha] for v in s]


def categorical_colors(keys, alpha: int = 210) -> list[list[int]]:
    return [list(CATEGORICAL[zlib.crc32(str(k).encode()) % len(CATEGORICAL)]) + [alpha] for k in keys]


def _hex_rgb(h: str) -> list[int]:
    return [int(h[i:i + 2], 16) for i in (1, 3, 5)]


def delay_band_colors(minutes, alpha: int = 220) -> list[list[int]]:
    out = []
    for m in minutes:
        for upper, _label, hex_ in config.DELAY_BANDS:
            if pd.isna(m) or m <= upper:
                out.append(_hex_rgb(hex_) + [alpha])
                break
    return out


# ---- pydeck ----------------------------------------------------------------
def points_deck(frame: pd.DataFrame, tooltip_html: str, *, center=None, zoom=None,
                radius="radius", extra_layers=()) -> pdk.Deck:
    """frame needs lon, lat, color and the fields used in tooltip_html (all JSON-safe)."""
    lat, lon = center or config.WARSAW_CENTER
    layer = pdk.Layer(
        "ScatterplotLayer", data=frame, get_position="[lon, lat]", get_fill_color="color",
        get_radius=radius if radius in frame.columns else 80, radius_min_pixels=4, radius_max_pixels=16,
        pickable=True, stroked=True, get_line_color=[255, 255, 255], line_width_min_pixels=1)
    return pdk.Deck(
        layers=[*extra_layers, layer],
        initial_view_state=pdk.ViewState(latitude=lat, longitude=lon, zoom=zoom or config.DEFAULT_ZOOM),
        tooltip={"html": tooltip_html, "style": {"fontSize": "12px"}}, map_style=None)


VEHICLE_TOOLTIP = ("<b>Route {route_short_name}</b><br/>Vehicle: {side_number}<br/>Trip: {trip_id}<br/>"
                   "Time (Warsaw): {time_local}<br/>Near-stop dev.: {near_txt} min<br/>"
                   "Predicted delay: {pred_txt} min<br/>Status: {prediction_status}")


def vehicle_deck(frame: pd.DataFrame, color_by: str = "Route", show_heading: bool = False) -> pdk.Deck:
    """frame comes from transforms.vehicle_map_frame."""
    d = frame.copy()
    if color_by == "Near-stop deviation":
        d["color"] = sequential_colors(d["near_min"], "viridis")
    elif color_by == "Predicted delay":
        d["color"] = sequential_colors(d["pred_min"], "plasma")
    else:
        d["color"] = categorical_colors(d["route_short_name"])
    d["radius"] = 70
    cols = ["lon", "lat", "color", "radius", "route_short_name", "side_number", "trip_id", "time_local",
            "near_txt", "pred_txt", "prediction_status"]
    extra = []
    if show_heading and "bearing" in d and d["bearing"].notna().any():
        import numpy as np
        h = d[d["bearing"].notna()].copy()
        rad = np.deg2rad(h["bearing"])
        h["lat2"] = h["lat"] + np.cos(rad) * 0.0018
        h["lon2"] = h["lon"] + np.sin(rad) * 0.0018 / np.cos(np.deg2rad(h["lat"]))
        extra.append(pdk.Layer("LineLayer", data=h[["lon", "lat", "lon2", "lat2"]],
                               get_source_position="[lon, lat]", get_target_position="[lon2, lat2]",
                               get_color=[40, 40, 40, 200], get_width=2, width_min_pixels=2))
    return points_deck(d[cols], VEHICLE_TOOLTIP, extra_layers=extra)


STOP_TOOLTIP = ("<b>{stop_name}</b> ({stop_id})<br/>Mean delay: {mean_txt} min<br/>"
                "On time {on_txt}% · Late {late_txt}% · Very late {very_txt}%<br/>Visits: {visits}")


def stops_deck(stops: pd.DataFrame, scale_by_visits: bool, center=None, zoom=None) -> pdk.Deck:
    d = stops.copy()
    d["color"] = delay_band_colors(d["mean_delay_min"])
    d["radius"] = 40 + (d["visits"].astype(float) ** 0.5) * 1.2 if scale_by_visits else 70
    d["mean_txt"] = transforms.fmt_series(d, "mean_delay_min", "{:.2f}")
    for src, dst in (("on_time_share", "on_txt"), ("late_share", "late_txt"), ("very_late_share", "very_txt")):
        d[dst] = transforms.fmt_series(d, src)
    d["stop_name"] = d["stop_name"].fillna("?").astype(str)
    d["stop_id"] = d["stop_id"].astype(str)
    d["visits"] = d["visits"].astype(int)
    cols = ["lon", "lat", "color", "radius", "stop_name", "stop_id", "mean_txt", "on_txt", "late_txt",
            "very_txt", "visits"]
    return points_deck(d[cols], STOP_TOOLTIP, center=center, zoom=zoom)


# ---- Altair: live ----------------------------------------------------------
def histogram(df: pd.DataFrame, col: str, threshold: float, title: str) -> alt.LayerChart:
    bars = alt.Chart(df).mark_bar(color="#1f77b4").encode(
        x=alt.X(f"{col}:Q", bin=alt.Bin(step=1), title=title, axis=alt.Axis(**AXIS)),
        y=alt.Y("count():Q", title="Vehicles", axis=alt.Axis(**AXIS)))
    rule = alt.Chart(pd.DataFrame({"t": [threshold]})).mark_rule(color="#d7191c", strokeWidth=2, strokeDash=[6, 3]).encode(
        x="t:Q", tooltip=[alt.Tooltip("t:Q", title="Alert threshold (min)")])
    return alt.layer(bars, rule).properties(height=260)


def scatter_with_identity(df: pd.DataFrame, x: str, y: str, x_title: str, y_title: str) -> alt.LayerChart:
    lo, hi = float(min(df[x].min(), df[y].min())), float(max(df[x].max(), df[y].max()))
    pts = alt.Chart(df).mark_circle(size=60, opacity=.7).encode(
        x=alt.X(f"{x}:Q", title=x_title, axis=alt.Axis(**AXIS)), y=alt.Y(f"{y}:Q", title=y_title, axis=alt.Axis(**AXIS)),
        color=alt.Color("prediction_status:N", title="Status"),
        tooltip=["side_number", "route_short_name", alt.Tooltip(f"{x}:Q", format=".1f"), alt.Tooltip(f"{y}:Q", format=".1f")])
    ident = alt.Chart(pd.DataFrame({"a": [lo, hi], "b": [lo, hi]})).mark_line(color="gray", strokeDash=[5, 4]).encode(x="a:Q", y="b:Q")
    return alt.layer(pts, ident).properties(height=300)


def line_trend(df: pd.DataFrame, x: str, y: str, y_title: str, color: str | None = None) -> alt.Chart:
    enc = dict(x=alt.X(f"{x}:T", title="Time (Warsaw)", axis=alt.Axis(**AXIS)),
               y=alt.Y(f"{y}:Q", title=y_title, scale=alt.Scale(zero=False), axis=alt.Axis(**AXIS)),
               tooltip=[alt.Tooltip(f"{x}:T", title="Time", format="%H:%M"), alt.Tooltip(f"{y}:Q", format=".2f")])
    if color:
        enc["color"] = alt.Color(f"{color}:N", title=None)
        enc["tooltip"].append(color)
    return alt.Chart(df).mark_line(point=True).encode(**enc).properties(height=260)


# ---- Altair: history -------------------------------------------------------
def trend_chart(d: pd.DataFrame, y_title: str, x_title: str = "Service date",
                weather_title: str | None = None) -> alt.LayerChart:
    """d: day, weekday, is_weekend, y, visits, data ('complete day'/'incomplete day'), optional w."""
    d = d.sort_values("day")
    x = alt.X("day:T", title=x_title, axis=alt.Axis(format="%d %b", **AXIS))
    layers = []
    weekend = d[d["is_weekend"]][["day"]].assign(day2=lambda f: f["day"] + pd.Timedelta(days=1))
    if not weekend.empty:
        layers.append(alt.Chart(weekend).mark_rect(color="#888888", opacity=.14).encode(x=x, x2="day2:T"))
    complete = transforms.contiguous_segments(d, d["data"] == "complete day")
    layers.append(alt.Chart(complete).mark_line(color="#8a8a8a").encode(
        x=x, y=alt.Y("y:Q", title=y_title, axis=alt.Axis(**AXIS)), detail="segment:N"))
    layers.append(alt.Chart(d).mark_circle(size=70).encode(
        x=x, y="y:Q",
        color=alt.Color("data:N", title=None, scale=alt.Scale(domain=["complete day", "incomplete day"],
                                                              range=["#1f77b4", "#d62728"])),
        tooltip=[alt.Tooltip("day:T", title="Date", format="%Y-%m-%d"), "weekday",
                 alt.Tooltip("y:Q", title=y_title, format=".2f"), alt.Tooltip("visits:Q", format=","),
                 alt.Tooltip("data:N", title="Data")]))
    main = alt.layer(*layers)
    if weather_title and "w" in d:
        wl = alt.Chart(d).mark_line(color="#ff7f0e", strokeDash=[5, 3],
                                    point=alt.OverlayMarkDef(color="#ff7f0e", size=30)).encode(
            x=x, y=alt.Y("w:Q", title=weather_title, axis=alt.Axis(titleColor="#ff7f0e", orient="right", **AXIS)),
            tooltip=[alt.Tooltip("day:T", title="Date", format="%Y-%m-%d"),
                     alt.Tooltip("w:Q", title=weather_title, format=".2f")])
        return alt.layer(main, wl).resolve_scale(y="independent").properties(height=340)
    return main.properties(height=340)


def ranking_chart(df: pd.DataFrame, label_col: str, short_col: str, tooltip: list, by_vehicle: bool,
                  y_title: str) -> alt.LayerChart:
    """df is already in display order (best first in the list = top bar)."""
    order = df[short_col].tolist()  # short, collision-free labels on the axis; full names in the tooltip
    vmin, vmax = float(df["mean_delay_min"].min()), float(df["mean_delay_min"].max())
    lo = min(0.0, vmin * 1.2)
    hi = max(vmax * 1.2, 0.5)  # right padding so the last tick and value labels are never clipped
    x = alt.X("mean_delay_min:Q", title="Mean delay (min)", scale=alt.Scale(domain=[lo, hi], nice=True),
              axis=alt.Axis(**AXIS))
    y = alt.Y(f"{short_col}:N", sort=order, title=y_title,
              axis=alt.Axis(labelFontSize=13, titleFontSize=13, labelLimit=0, labelOverlap=False))
    if by_vehicle:
        color = alt.Color("vehicle_kind:N", title="Vehicle", scale=alt.Scale(
            domain=["Bus", "Tram", "Unknown"], range=[config.BUS_COLOR, config.TRAM_COLOR, config.UNKNOWN_COLOR]))
    else:
        color = alt.value(config.BUS_COLOR)
    bars = alt.Chart(df).mark_bar().encode(x=x, y=y, color=color, tooltip=tooltip)
    text = alt.Chart(df).mark_text(align="left", dx=4, fontSize=12).encode(
        x=x, y=alt.Y(f"{short_col}:N", sort=order), text=alt.Text("mean_delay_min:Q", format=".2f"))
    return alt.layer(bars, text).properties(height=alt.Step(30))


def hour_profile_chart(h: pd.DataFrame) -> alt.LayerChart:
    """h: full grid day_type x hour_local (0-23) with mean_delay_min (NaN = no data), visits, shares."""
    h = h.sort_values(["day_type", "hour_local"])
    segs = transforms.contiguous_segments(h, h["mean_delay_min"].notna(), by="day_type")
    x = alt.X("hour_local:O", title="Hour (Warsaw time)", scale=alt.Scale(domain=list(range(24))),
              axis=alt.Axis(labelAngle=0, **AXIS))
    color = alt.Color("day_type:N", title=None, scale=alt.Scale(domain=["weekday", "weekend"], range=["#1f77b4", "#ff7f0e"]))
    tips = [alt.Tooltip("hour_local:O", title="Hour"), alt.Tooltip("day_type:N", title="Day type"),
            alt.Tooltip("mean_delay_min:Q", title="Mean delay (min)", format=".2f")]
    for col, title in (("visits", "Visits"), ("on_time_share", "On time %"), ("late_share", "Late %"),
                       ("very_late_share", "Very late %")):
        if col in h:
            tips.append(alt.Tooltip(f"{col}:Q", title=title, format=",.1f" if col != "visits" else ","))
    y = alt.Y("mean_delay_min:Q", title="Mean delay (min)", axis=alt.Axis(**AXIS))
    line = alt.Chart(segs).mark_line().encode(x=x, y=y, color=color, detail="segment:N")
    pts = alt.Chart(segs).mark_circle(size=55).encode(x=x, y=y, color=color, tooltip=tips)
    return alt.layer(line, pts).properties(height=300)


def composition_chart(parts: dict[str, float]) -> alt.Chart:
    df = pd.DataFrame({"part": list(parts), "pct": list(parts.values()), "bar": "Share of stop visits"})
    df["order"] = range(len(df))
    return alt.Chart(df).mark_bar().encode(
        x=alt.X("pct:Q", stack="normalize", title="Share of stop visits", axis=alt.Axis(format="%", **AXIS)),
        y=alt.Y("bar:N", title=None, axis=None),
        color=alt.Color("part:N", title=None, sort=list(parts), scale=alt.Scale(
            domain=list(parts), range=[config.COMPOSITION_COLORS[k] for k in parts])),
        order=alt.Order("order:Q"),
        tooltip=["part", alt.Tooltip("pct:Q", title="%", format=".1f")]).properties(height=70)
