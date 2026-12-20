import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

TESTS = Path(__file__).resolve().parent
if str(TESTS) not in sys.path:
    sys.path.insert(0, str(TESTS))

import conftest_dashboard  # noqa: E402, F401
import config  # noqa: E402
import transforms as t  # noqa: E402


def test_most_recent_keeps_newest_and_does_not_mutate():
    df = pd.DataFrame({"side_number": ["a", "a", "b"],
                       "event_time": pd.to_datetime(["2026-01-01 10:00", "2026-01-01 10:05", "2026-01-01 09:00"], utc=True),
                       "v": [1, 2, 3]})
    before = df.copy()
    out = t.most_recent(df, ["side_number"])
    assert sorted(out["v"]) == [2, 3]
    pd.testing.assert_frame_equal(df, before)


def test_to_warsaw_naive_aware_and_dst():
    s = pd.Series([datetime(2026, 1, 15, 12), datetime(2026, 7, 15, 12, tzinfo=timezone.utc)])
    out = t.to_warsaw(s)
    assert out.iloc[0].hour == 13  # CET (UTC+1)
    assert out.iloc[1].hour == 14  # CEST (UTC+2)
    before, after = t.to_warsaw(pd.Series([datetime(2026, 3, 29, 0, 30)])), t.to_warsaw(pd.Series([datetime(2026, 3, 29, 1, 30)]))
    assert (before.iloc[0].hour, after.iloc[0].hour) == (1, 3)  # DST jump skips 02:xx


def test_to_minutes_early_and_late_only_clamped():
    df = pd.DataFrame({"mean_delay_s": [120], "on_time_share": [0.7], "late_share": [0.4], "very_late_share": [0.1]})
    out = t.to_minutes(df)
    assert out["mean_delay_min"].iloc[0] == 2.0
    assert out["early_share"].iloc[0] == 0  # 1 - 0.7 - 0.4 < 0 -> clamped
    assert round(out["late_only_share"].iloc[0], 1) == 30.0
    assert out["on_time_share"].iloc[0] == 70.0
    assert df["on_time_share"].iloc[0] == 0.7  # input untouched


def test_weighted_kpis_empty_and_zero_visits():
    assert t.weighted_kpis(pd.DataFrame(), "2026-01-01", "2026-01-31")["has_data"] is False
    city = pd.DataFrame({"service_date": pd.to_datetime(["2026-01-01"]), "visits": [0], "mean_delay_s": [60.0],
                         "on_time_share": [.8], "late_share": [.1], "very_late_share": [.02]})
    k = t.weighted_kpis(city, "2026-01-01", "2026-01-31")
    assert k["has_data"] is False and k["visits"] == 0


def test_weighted_kpis_weighting():
    city = pd.DataFrame({"service_date": pd.to_datetime(["2026-01-01", "2026-01-02"]), "visits": [100, 300],
                         "mean_delay_s": [60.0, 180.0], "on_time_share": [.8, .6], "late_share": [.1, .3],
                         "very_late_share": [.0, .1]})
    k = t.weighted_kpis(city, "2026-01-01", "2026-01-02")
    assert round(k["mean_delay_min"], 2) == 2.5
    assert round(k["on_time"], 1) == 65.0 and round(k["late"], 1) == 25.0
    assert round(k["early"] + k["on_time"] + k["late_only"] + k["very_late"], 6) == 100


def test_status_counts_has_all_six_and_other():
    df = pd.DataFrame({"prediction_status": ["trained", "mock", "weird", None]})
    out = t.status_counts(df)
    assert set(config.ALL_PREDICTION_STATUSES) <= set(out)
    assert out["trained"] == 1 and out["mock"] == 1 and out["other"] == 1 and out["error"] == 0


def test_filter_vehicle_type():
    live = pd.DataFrame({"route_type": [0, 3, None, "tram"]})
    assert len(t.filter_vehicle_type(live, "Tram")) == 2
    assert len(t.filter_vehicle_type(live, "Bus")) == 1
    assert len(t.filter_vehicle_type(live, "All")) == 4  # unknown stays in All
    hist = pd.DataFrame({"vehicle": ["bus", "tram", "bus"]})
    assert len(t.filter_vehicle_type(hist, "Bus")) == 2


def test_truncate_label_and_unique():
    assert t.truncate_label("abc", 5) == "abc"
    assert t.truncate_label("abcdefghij", 5).endswith("…") and len(t.truncate_label("abcdefghij", 5)) == 5
    assert t.unique_short_labels(["abcdefgh1", "abcdefgh2"], 5) == ["abcdefgh1", "abcdefgh2"]


def test_hour_buckets_across_midnight_and_year():
    out = t.hour_buckets(datetime(2026, 12, 31, 23, 40, tzinfo=timezone.utc), datetime(2027, 1, 1, 0, 20, tzinfo=timezone.utc))
    assert out == ["2026-12-31-23", "2027-01-01-00"]


def test_hour_buckets_dst_day_is_utc_based():
    out = t.hour_buckets(datetime(2026, 3, 29, 0, 30, tzinfo=timezone.utc), datetime(2026, 3, 29, 2, 10, tzinfo=timezone.utc))
    assert out == ["2026-03-29-00", "2026-03-29-01", "2026-03-29-02"]


def test_truncation_detection():
    assert t.is_truncated(20000, 20000) and not t.is_truncated(19999, 20000)


def test_contiguous_segments_break_on_invalid():
    df = pd.DataFrame({"x": range(5)})
    out = t.contiguous_segments(df, [True, True, False, True, True])
    assert out["segment"].nunique() == 2 and len(out) == 4


def test_pearson_and_previous_period():
    r, n = t.pearson(pd.Series([1, 2, 3, 4]), pd.Series([2, 4, 6, 8]))
    assert round(r, 6) == 1.0 and n == 4
    assert np.isnan(t.pearson(pd.Series([1, 1, 1]), pd.Series([1, 2, 3]))[0])
    assert t.previous_period("2026-01-11", "2026-01-20", "2026-01-01") == (pd.Timestamp("2026-01-01"), pd.Timestamp("2026-01-10"))
    assert t.previous_period("2026-01-05", "2026-01-20", "2026-01-01") is None


def test_natural_key_numeric_first():
    assert sorted(["N01", "10", "2", "E-1"], key=t.natural_key) == ["2", "10", "E-1", "N01"]
