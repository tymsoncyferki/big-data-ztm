"""Smoke tests: every view renders for normal / empty / mock-only / all-status data and on Cassandra errors."""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

TESTS = Path(__file__).resolve().parent
if str(TESTS) not in sys.path:
    sys.path.insert(0, str(TESTS))

import conftest_dashboard  # noqa: E402
import config  # noqa: E402
import data  # noqa: E402

APP = str(conftest_dashboard.DASH / "app.py")
VIEWS = ["GPS Vehicles", "ML Predictions", "Weather & Air Quality", "Delay History"]
NOW = datetime.now(timezone.utc)


def gps_frame(statuses):
    n = 24
    rng = np.random.default_rng(1)
    st_ = [statuses[i % len(statuses)] for i in range(n)]
    return pd.DataFrame({
        "event_time": [pd.Timestamp(NOW - timedelta(minutes=i)) for i in range(n)],
        "side_number": [f"V{i}" for i in range(n)], "trip_id": [f"T{i}" for i in range(n)],
        "route_short_name": [str(100 + i % 4) for i in range(n)], "route_type": [3, 0] * (n // 2),
        "lat": 52.2 + rng.random(n) / 20, "lon": 21.0 + rng.random(n) / 20, "bearing": rng.random(n) * 360,
        "stop_id": "s", "near_stop_deviation_s": rng.normal(60, 120, n),
        "predicted_delay_s": [None if s in ("unavailable", "disabled", "error") else float(v)
                              for s, v in zip(st_, rng.normal(300, 200, n))],
        "prediction_horizon_s": 600, "prediction_status": st_, "model_version": "m1"})


def live(frame):
    return data.LiveResult(frame=frame, window_start=NOW - timedelta(minutes=30), window_end=NOW,
                           rows_read=len(frame), max_rows_per_shard=20000)


def weather_frame():
    t0 = pd.Timestamp(NOW)
    return pd.DataFrame({"event_time": [t0, t0 - pd.Timedelta(minutes=10)] * 2, "station_id": ["a", "a", "b", "b"],
                         "station_name": ["Torwar", "Torwar", "Okęcie", "Okęcie"], "lat": [52.2, 52.2, 52.15, 52.15],
                         "lon": [21.0, 21.0, 20.95, 20.95], "temp_air": [5.0, 4.5, 6.0, 5.5], "temp_road": 3.0,
                         "humidity": 80.0, "wind_speed": 3.0, "wind_dir": 180.0, "precip_intensity": [0.0, 0.0, 0.2, 0.1]})


def air_frame():
    t0 = pd.Timestamp(NOW)
    return pd.DataFrame({"event_time": [t0, t0 - pd.Timedelta(minutes=10)] * 2, "station_id": ["a", "a", "b", "b"],
                         "station_name": ["A", "A", "B", "B"], "lat": 52.2, "lon": 21.0,
                         "param_code": ["PM10"] * 4, "value": [20.0, 25.0, 30.0, 35.0], "unit": "µg/m3"})


def history_frames():
    days = pd.date_range("2026-05-01", periods=20)
    city = pd.DataFrame({"service_date": days, "visits": 1000, "incomplete": [i % 7 == 3 for i in range(20)],
                         "mean_delay_s": np.linspace(60, 200, 20), "on_time_share": .7, "late_share": .2,
                         "very_late_share": .05, "temp_air_mean": np.linspace(5, 15, 20),
                         "temp_road_min": np.linspace(0, 10, 20), "precip_share": np.linspace(0, .5, 20)})
    routes = pd.DataFrame({"route_short_name": ["100", "N01", "17"], "vehicle": ["bus", "bus", "tram"],
                           "visits": [5000, 300, 9000], "mean_delay_s": [120.0, 60.0, 300.0], "on_time_share": .6,
                           "late_share": .3, "very_late_share": .1, "period_start": "2026-05-01", "period_end": "2026-05-20"})
    stops = pd.DataFrame({"stop_id": ["1", "2"], "stop_name": ["Centrum", None], "lat": [52.2, None], "lon": [21.0, None],
                          "visits": [4000, 5000], "mean_delay_s": [100.0, 400.0], "on_time_share": .6, "late_share": .3,
                          "very_late_share": .1})
    return city, routes, stops


def patch(monkeypatch, statuses, empty=False, boom=False):
    def recent(dataset, window_min=30, max_rows_per_shard=20000):
        if boom:
            raise RuntimeError("Cassandra down")
        frames = {"gps": gps_frame(statuses), "weather": weather_frame(), "air": air_frame()}
        f = frames[dataset]
        return live(f.iloc[0:0] if empty else f)
    city, routes, stops = history_frames()
    hours = pd.DataFrame({"route_short_name": "100", "is_weekend": [False, True], "hour_local": [8, 9],
                          "mean_delay_s": [100.0, 200.0], "visits": 50, "on_time_share": .6, "late_share": .3, "very_late_share": .1})
    daily = pd.DataFrame({"service_date": city["service_date"], "route_short_name": "100", "vehicle": "bus",
                          "visits": 100, "mean_delay_s": 90.0})
    empty_ = lambda df: df.iloc[0:0] if empty else df

    def maybe_boom(df):
        if boom:
            raise RuntimeError("Cassandra down")
        return empty_(df)
    monkeypatch.setattr(data, "recent_rows", recent)
    monkeypatch.setattr(data, "city_daily_delays", lambda: maybe_boom(city))
    monkeypatch.setattr(data, "route_delays", lambda: maybe_boom(routes))
    monkeypatch.setattr(data, "stop_delays", lambda: maybe_boom(stops))
    monkeypatch.setattr(data, "route_hours", lambda r: hours)
    monkeypatch.setattr(data, "route_daily", lambda r: daily)


SCENARIOS = {
    "normal": (["trained", "unavailable"], False),
    "empty": (["trained"], True),
    "mock_only": (["mock"], False),
    "all_statuses": (list(config.ALL_PREDICTION_STATUSES), False),
}


@pytest.mark.parametrize("view", VIEWS)
@pytest.mark.parametrize("scenario", SCENARIOS)
def test_views_render(monkeypatch, view, scenario):
    statuses, empty = SCENARIOS[scenario]
    patch(monkeypatch, statuses, empty)
    at = AppTest.from_file(APP, default_timeout=60)
    at.session_state["view"] = view
    at.run()
    assert not at.exception, [e.value for e in at.exception]
    unexpected = [e.value for e in at.error if "Inference failed" not in e.value]  # status banner is expected
    assert not unexpected, unexpected
    if scenario == "all_statuses" and view in ("GPS Vehicles", "ML Predictions"):
        assert any("Inference failed" in e.value for e in at.error)
    if scenario == "mock_only" and view in ("GPS Vehicles", "ML Predictions"):
        assert any("MOCK" in w.value for w in at.warning)


@pytest.mark.parametrize("view", VIEWS)
def test_cassandra_error_is_friendly(monkeypatch, view):
    patch(monkeypatch, ["trained"], boom=True)
    at = AppTest.from_file(APP, default_timeout=60)
    at.session_state["view"] = view
    at.run()
    assert not at.exception
    assert any("Could not read data" in e.value for e in at.error)
