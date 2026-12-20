import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

TESTS = Path(__file__).resolve().parent
if str(TESTS) not in sys.path:
    sys.path.insert(0, str(TESTS))

import conftest_dashboard  # noqa: E402, F401
import config  # noqa: E402
import data  # noqa: E402

COLS = config.LIVE_COLUMNS["gps"]


class FakePrepared:
    def __init__(self, q):
        self.query_string = q


class FakeSession:
    def prepare(self, q):
        self.prepared = FakePrepared(q)
        return self.prepared


class FakeResult(list):
    column_names = COLS


def row(ts):
    return (ts, "s1", "trip", "100", 3, 52.2, 21.0, 90.0, "stop", 30, 60, 600, "trained", "v1")


def make_executor(per_partition_rows, log):
    def executor(session, stmt, params, concurrency, raise_on_first_error):
        log.append((stmt, list(params), concurrency))
        return [(True, FakeResult(per_partition_rows(p))) for p in params]
    return executor


NOW = datetime(2026, 6, 1, 10, 20, tzinfo=timezone.utc)


def test_query_shape_and_partition_fanout():
    log = []
    res = data.fetch_live(FakeSession(), "gps", 30, 20000, now=NOW, executor=make_executor(lambda p: [], log))
    stmt, params, concurrency = log[0]
    q = stmt.query_string
    assert "event_time >= ?" in q and "SELECT *" not in q and "LIMIT ?" in q
    assert all(c in q for c in COLS)
    assert len(params) == 1 * config.STREAM_SHARDS if False else len(params) == 2 * config.STREAM_SHARDS  # 09:50 -> 09 and 10
    assert len({(p[0], p[1]) for p in params}) == len(params)  # once per (bucket, shard)
    assert concurrency == config.CONCURRENCY
    assert res.frame.empty and list(res.frame.columns) == COLS and not res.truncated


def test_truncation_reports_effective_window():
    # every partition returns exactly the cap, newest rows only (last 10 minutes)
    def rows(p):
        base = datetime(2026, 6, 1, 10, 10)  # naive UTC
        return [row(base.replace(second=i % 60)) for i in range(p[-1])]
    log = []
    res = data.fetch_live(FakeSession(), "gps", 30, 100, now=NOW, executor=make_executor(rows, log))
    assert res.truncated and res.truncated_partitions == 2 * config.STREAM_SHARDS
    assert res.effective_window_start > res.window_start
    assert res.effective_minutes < res.requested_minutes
    assert res.rows_read == 100 * 2 * config.STREAM_SHARDS


def test_failed_query_raises():
    def bad(session, stmt, params, concurrency, raise_on_first_error):
        return [(False, RuntimeError("boom"))]
    try:
        data.fetch_live(FakeSession(), "gps", 30, 10, now=NOW, executor=bad)
    except RuntimeError as exc:
        assert "boom" in str(exc)
    else:
        raise AssertionError("expected RuntimeError")


def test_empty_history_table_has_expected_columns():
    class S:
        def execute(self, stmt, params=None):
            r = FakeResult()
            r.column_names = []
            return r
    for table, cols in config.HISTORY_COLUMNS.items():
        df = data.read_table(S(), table)
        assert df.empty and list(df.columns) == cols
