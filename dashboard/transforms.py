"""Pure pandas helpers (no Streamlit, no Cassandra). Unit tested."""
from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

import config

STATUSES = config.ALL_PREDICTION_STATUSES


# ---- time ------------------------------------------------------------------
def _utc(dt: datetime) -> datetime:
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def hour_buckets(start: datetime, end: datetime) -> list[str]:
    """Distinct UTC hour buckets (YYYY-MM-DD-HH) overlapping [start, end]."""
    start, end = _utc(start), _utc(end)
    cur = start.replace(minute=0, second=0, microsecond=0)
    out = []
    while cur <= end:
        out.append(cur.strftime("%Y-%m-%d-%H"))
        cur += timedelta(hours=1)
    return out


def is_truncated(n_rows: int, cap: int) -> bool:
    return cap > 0 and n_rows >= cap


def to_warsaw(series: pd.Series) -> pd.Series:
    """Vectorised UTC -> Europe/Warsaw. Naive values are treated as UTC."""
    return pd.to_datetime(series, utc=True).dt.tz_convert(config.WARSAW_TZ)


def format_local(value) -> str:
    if value is None or pd.isna(value):
        return "—"
    return to_warsaw(pd.Series([value])).iloc[0].strftime("%Y-%m-%d %H:%M:%S")


# ---- generic ---------------------------------------------------------------
def most_recent(df: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    """Latest row per key by event_time. Never mutates the input."""
    if df is None:
        return pd.DataFrame()
    if df.empty or "event_time" not in df.columns:
        return df.copy()
    keys = [k for k in keys if k in df.columns]
    out = df.sort_values("event_time", ascending=False)
    return (out.drop_duplicates(subset=keys) if keys else out).reset_index(drop=True)


def has_columns(df: pd.DataFrame, *cols: str) -> bool:
    return df is not None and all(c in df.columns for c in cols)


def truncate_label(text, n: int = 28) -> str:
    text = "" if text is None else str(text)
    return text if len(text) <= n else text[: max(n - 1, 1)].rstrip() + "…"


def unique_short_labels(labels, n: int = 28) -> list[str]:
    """Truncated labels; labels that would collide after truncation stay in full."""
    full = [str(x) for x in labels]
    short = [truncate_label(x, n) for x in full]
    counts = pd.Series(short).value_counts()
    return [f if counts[s] > 1 else s for f, s in zip(full, short)]


def natural_key(value):
    """Numeric routes first (ordered as numbers), then letter-prefixed ones."""
    s = str(value)
    m = re.match(r"^(\d+)(.*)$", s)
    return (0, int(m.group(1)), m.group(2)) if m else (1, 0, s)


def vehicle_kind(value) -> str:
    """Bus / Tram / Unknown from GTFS route_type (number) or a vehicle label."""
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return "Unknown"
    s = str(value).strip().lower()
    if "tram" in s:
        return "Tram"
    if "bus" in s:
        return "Bus"
    try:
        n = int(float(s))
    except ValueError:
        return "Unknown"
    if n == 0 or 900 <= n <= 999:
        return "Tram"
    if n == 3 or 700 <= n <= 799:
        return "Bus"
    return "Unknown"


def filter_vehicle_type(df: pd.DataFrame, kind: str | None) -> pd.DataFrame:
    """Bus / Tram / All using route_type (live) or vehicle (history)."""
    col = next((c for c in ("route_type", "vehicle") if c in df.columns), None)
    if kind in (None, "All") or col is None:
        return df.copy()
    return df[df[col].map(vehicle_kind) == kind].copy()


# ---- delay metrics ---------------------------------------------------------
def to_minutes(df: pd.DataFrame) -> pd.DataFrame:
    """Adds mean_delay_min, early_share, late_only_share; shares become percent."""
    d = df.copy()
    if "mean_delay_s" in d:
        d["mean_delay_min"] = (d["mean_delay_s"] / 60).round(2)
    if {"on_time_share", "late_share"} <= set(d.columns):
        d["early_share"] = (1 - d["on_time_share"] - d["late_share"]).clip(lower=0)
    if {"late_share", "very_late_share"} <= set(d.columns):
        d["late_only_share"] = (d["late_share"] - d["very_late_share"]).clip(lower=0)
    for col in ("on_time_share", "late_share", "very_late_share", "early_share", "late_only_share"):
        if col in d:
            d[col] = (d[col] * 100).round(1)
    return d


def weighted_kpis(city: pd.DataFrame, start, end) -> dict:
    """Visits-weighted KPIs for [start, end] (percent / minutes). Safe on empty input."""
    zero = {"has_data": False, "visits": 0, "mean_delay_min": 0.0, "early": 0.0, "on_time": 0.0,
            "late": 0.0, "late_only": 0.0, "very_late": 0.0}
    if city is None or city.empty or not has_columns(city, "service_date", "visits"):
        return zero
    days = pd.to_datetime(city["service_date"])
    period = city[(days >= pd.Timestamp(start)) & (days <= pd.Timestamp(end))]
    visits = float(period["visits"].sum())
    if visits <= 0:
        return zero

    def w(col):
        return float((period[col].fillna(0) * period["visits"]).sum() / visits) if col in period else 0.0

    on_time, late, very = w("on_time_share") * 100, w("late_share") * 100, w("very_late_share") * 100
    return {"has_data": True, "visits": int(visits), "mean_delay_min": w("mean_delay_s") / 60,
            "early": max(0.0, 100 - on_time - late), "on_time": on_time, "late": late,
            "late_only": max(0.0, late - very), "very_late": very}


def previous_period(start, end, data_start):
    """Previous equal-length period if it fits inside the data, else None."""
    start, end, data_start = pd.Timestamp(start), pd.Timestamp(end), pd.Timestamp(data_start)
    length = (end - start).days + 1
    prev_end = start - pd.Timedelta(days=1)
    prev_start = prev_end - pd.Timedelta(days=length - 1)
    return (prev_start, prev_end) if prev_start >= data_start else None


def pearson(x: pd.Series, y: pd.Series) -> tuple[float, int]:
    pair = pd.concat([pd.to_numeric(x, errors="coerce"), pd.to_numeric(y, errors="coerce")], axis=1).dropna()
    n = len(pair)
    if n < 3 or pair.iloc[:, 0].std() == 0 or pair.iloc[:, 1].std() == 0:
        return float("nan"), n
    return float(pair.iloc[:, 0].corr(pair.iloc[:, 1])), n


def contiguous_segments(df: pd.DataFrame, valid, by: str | None = None) -> pd.DataFrame:
    """Keeps valid rows and adds `segment`, which changes after every invalid row.
    Used as Altair `detail` so lines are broken across gaps instead of connecting them."""
    d = df.copy()
    d["_valid"] = np.asarray(valid, dtype=bool)
    brk = (~d["_valid"]).astype(int)
    seg = brk.groupby(d[by]).cumsum() if by else brk.cumsum()
    d["segment"] = (d[by].astype(str) + "-" if by else "") + seg.astype(str)
    return d[d["_valid"]].drop(columns="_valid")


# ---- prediction status -----------------------------------------------------
def status_counts(df: pd.DataFrame) -> dict[str, int]:
    out = {s: 0 for s in STATUSES}
    out["other"] = 0
    if df is None or df.empty or "prediction_status" not in df.columns:
        return out
    for value, n in df["prediction_status"].dropna().value_counts().items():
        out[value if value in STATUSES else "other"] += int(n)
    return out


# ---- live frames -----------------------------------------------------------
def add_live_columns(df: pd.DataFrame) -> pd.DataFrame:
    d = df.copy()
    if "event_time" in d:
        d["time_local"] = to_warsaw(d["event_time"]).dt.strftime("%Y-%m-%d %H:%M:%S")
    for src, dst in (("near_stop_deviation_s", "near_min"), ("predicted_delay_s", "pred_min"),
                     ("prediction_horizon_s", "horizon_min")):
        if src in d:
            d[dst] = pd.to_numeric(d[src], errors="coerce") / 60
    if "route_type" in d:
        d["vehicle_kind"] = d["route_type"].map(vehicle_kind)
    return d


def _fmt(series: pd.Series, spec: str = "{:.1f}") -> pd.Series:
    return series.map(lambda v: "—" if pd.isna(v) else spec.format(v))


def fmt_series(df: pd.DataFrame, col: str, spec: str = "{:.1f}") -> pd.Series:
    return _fmt(pd.to_numeric(df[col], errors="coerce"), spec) if col in df else pd.Series("—", index=df.index)


def vehicle_map_frame(df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """JSON-safe frame for the pydeck vehicle map. Returns (frame, dropped_rows_without_position)."""
    d = add_live_columns(df)
    for c in ("lat", "lon"):
        d[c] = pd.to_numeric(d[c], errors="coerce") if c in d else np.nan
    before = len(d)
    d = d.dropna(subset=["lat", "lon"]).copy()
    for c in ("route_short_name", "side_number", "trip_id", "prediction_status"):
        d[c] = d[c].fillna("—").astype(str) if c in d else "—"
    for c in ("near_min", "pred_min"):
        if c not in d:
            d[c] = np.nan
    d["near_txt"] = _fmt(d["near_min"])
    d["pred_txt"] = _fmt(d["pred_min"])
    if "time_local" not in d:
        d["time_local"] = "—"
    if "bearing" in d:
        d["bearing"] = pd.to_numeric(d["bearing"], errors="coerce")
    return d.reset_index(drop=True), before - len(d)
