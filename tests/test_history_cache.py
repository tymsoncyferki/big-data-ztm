"""Level 1: RollingGpsHistory rules. Needs no Spark."""
import time
from datetime import datetime

import pytest

from streaming_world import add_source_paths

add_source_paths()
from gps_history_cache import RollingGpsHistory, identity, utc_epoch  # noqa: E402

B = 1_800_000_000


def row(t, side="1001", **extra):
    return {"trip_id": "T1", "side_number": side, "service_date": "2026-11-16",
            "event_time": datetime.fromtimestamp(t), **extra}


def times(rows):
    return sorted(utc_epoch(r["event_time"]) - B for r in rows)


def warm(records=(), first=B, last=B + 30, **kw):
    cache = RollingGpsHistory(20, **kw)
    cache.initialize(records, first, last)
    return cache


@pytest.mark.parametrize("minutes,rows", [(0, 10), (-1, 10), (20, 0)])
def test_rejects_non_positive_limits(minutes, rows):
    with pytest.raises(ValueError):
        RollingGpsHistory(minutes, rows)


def test_initialize_keeps_exactly_the_window():
    cache = warm([row(B + d) for d in (-1201, -1200, 0, 30, 31)])
    assert times(cache.snapshot([row(B)], B, B + 30)) == [-1200, 0, 30]


def test_initialize_over_capacity_resets():
    cache = RollingGpsHistory(20, max_rows=1)
    with pytest.raises(ValueError):
        cache.initialize([row(B), row(B + 1)], B, B + 30)
    assert not cache.initialized


def test_snapshot_returns_only_active_trips_and_copies():
    cache = warm([row(B, lat=1.0), row(B, side="2002")])
    out = cache.snapshot([row(B)], B, B + 30)
    assert len(out) == 1
    out[0]["lat"] = 99.0
    assert cache.snapshot([row(B)], B, B + 30)[0]["lat"] == 1.0


def test_commit_is_idempotent_and_latest_wins():
    cache = warm()
    cache.commit([row(B, lat=1.0)], B + 30)
    cache.commit([row(B, lat=2.0)], B + 30)
    out = cache.snapshot([row(B)], B, B + 30)
    assert [r["lat"] for r in out] == [2.0]
    assert identity(row(B)) == identity(row(B, lat=5.0))


def test_commit_on_cold_cache_is_ignored():
    cache = RollingGpsHistory(20)
    cache.commit([row(B)], B)
    assert not cache.initialized


def test_commit_prunes_rows_older_than_window_plus_buffer():
    cache = warm([row(B)])
    cache.commit([row(B + 1321)], B + 1321)
    assert not cache.covers(B, B)
    assert times(cache.snapshot([row(B)], B + 1321, B + 1321)) == [1321]


def test_commit_over_capacity_resets():
    cache = warm(max_rows=1)
    cache.commit([row(B), row(B + 1)], B + 30)
    assert not cache.initialized


def test_snapshot_refuses_uncovered_window():
    with pytest.raises(ValueError):
        warm().snapshot([row(B - 60)], B - 60, B)


def test_steady_stream_keeps_using_the_cache():
    """Guards the R1 fix: newer batches must still be served from memory."""
    cache = warm()
    for i in range(1, 20):
        first, last = B + 30 * i, B + 30 * i + 29
        assert cache.covers(first, last), f"batch {i} fell back"
        cache.commit([row(first), row(last)], last)


def test_r2_batch_one_second_early_after_warm_up_is_not_covered():
    """Current behaviour: safe fallback. Fallback rate is judged in the shadow run."""
    cache = warm()
    cache.commit([row(B)], B + 30)
    assert not cache.covers(B - 1, B + 60)



