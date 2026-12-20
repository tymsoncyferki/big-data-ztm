"""All Cassandra access. Read-only. The only module importing `cassandra`."""
from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import pandas as pd
import streamlit as st
from cassandra import OperationTimedOut
from cassandra.cluster import Cluster, NoHostAvailable
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.connection import ConnectionException
from cassandra.query import SimpleStatement, tuple_factory

import config
from transforms import hour_buckets, is_truncated


# ---- result type -----------------------------------------------------------
@dataclass
class LiveResult:
    frame: pd.DataFrame
    window_start: datetime
    window_end: datetime
    rows_read: int = 0
    truncated: bool = False
    truncated_partitions: int = 0
    effective_window_start: datetime | None = None
    filtered_in_pandas: bool = False  # clustering key did not allow a range predicate
    max_rows_per_shard: int = 0

    @property
    def shown_start(self) -> datetime:
        return self.effective_window_start or self.window_start

    @property
    def requested_minutes(self) -> float:
        return (self.window_end - self.window_start).total_seconds() / 60

    @property
    def effective_minutes(self) -> float:
        return max(0.0, (self.window_end - self.shown_start).total_seconds() / 60)


# ---- session ---------------------------------------------------------------
@st.cache_resource(show_spinner=False)
def cassandra_session():
    """Cached session; 3 attempts, 2 s apart, so the app survives Cassandra starting late."""
    last: Exception | None = None
    for attempt in range(1, config.CONNECT_ATTEMPTS + 1):
        cluster = Cluster([config.CASSANDRA_HOST], port=config.CASSANDRA_PORT, connect_timeout=10)
        try:
            session = cluster.connect(config.KEYSPACE)
        except Exception as exc:  # noqa: BLE001
            last = exc
            cluster.shutdown()
            if attempt < config.CONNECT_ATTEMPTS:
                time.sleep(config.CONNECT_BACKOFF_S)
            continue
        session.default_timeout = config.REQUEST_TIMEOUT_S
        session.row_factory = tuple_factory  # lighter than dicts, columns come from the result set
        return session
    raise last  # type: ignore[misc]


def is_connection_error(exc: BaseException) -> bool:
    return isinstance(exc, (NoHostAvailable, OperationTimedOut, ConnectionException))


# ---- schema helpers --------------------------------------------------------
def _table_meta(session, table: str):
    try:
        return session.cluster.metadata.keyspaces[config.KEYSPACE].tables[table]
    except Exception:  # noqa: BLE001 - metadata unavailable (fake session, schema not loaded)
        return None


def _select_columns(session, table: str, wanted: list[str]) -> list[str]:
    """Wanted columns that exist in the table (older schemas may lack some)."""
    meta = _table_meta(session, table)
    if meta is None:
        return list(wanted)
    return [c for c in wanted if c in meta.columns] or list(wanted)


def _event_time_is_first_clustering(session, table: str) -> bool:
    meta = _table_meta(session, table)
    if meta is None:
        return table == config.LIVE_TABLES["gps"]  # confirmed by the audit
    names = [c.name for c in meta.clustering_key]
    return bool(names) and names[0] == "event_time"


# ---- live reads ------------------------------------------------------------
def fetch_live(session, dataset: str, window_min: int, max_rows_per_shard: int,
               now: datetime | None = None, executor=execute_concurrent_with_args) -> LiveResult:
    """Time-bounded, concurrent read of every (hour bucket, shard) partition (FR-DATA-2/3)."""
    table = config.LIVE_TABLES[dataset]
    now = now or datetime.now(timezone.utc)
    cutoff = now - timedelta(minutes=window_min)
    cols = _select_columns(session, table, config.LIVE_COLUMNS[dataset])
    ranged = _event_time_is_first_clustering(session, table)

    select = f"SELECT {', '.join(cols)} FROM {table} WHERE hour_bucket=? AND shard=?"
    cql = select + (" AND event_time >= ? LIMIT ?" if ranged else " LIMIT ?")
    stmt = session.prepare(cql)
    cutoff_naive = cutoff.astimezone(timezone.utc).replace(tzinfo=None)
    params = []
    for bucket in hour_buckets(cutoff, now):
        for shard in range(config.STREAM_SHARDS):
            params.append((bucket, shard, cutoff_naive, max_rows_per_shard) if ranged
                          else (bucket, shard, max_rows_per_shard))

    results = executor(session, stmt, params, concurrency=config.CONCURRENCY, raise_on_first_error=False)

    frames, rows_read, trunc_parts, eff_start = [], 0, 0, None
    for ok, res in results:  # results are in params order, independent of completion order
        if not ok:
            raise res
        rows = list(res)
        if not rows:
            continue
        rows_read += len(rows)
        part = pd.DataFrame.from_records(rows, columns=list(res.column_names))
        part["event_time"] = pd.to_datetime(part["event_time"], utc=True)
        capped = is_truncated(len(rows), max_rows_per_shard)
        if capped:
            trunc_parts += 1
            oldest = part["event_time"].min().to_pydatetime()
            if oldest > cutoff and (eff_start is None or oldest > eff_start):
                eff_start = oldest
        if not ranged:
            part = part[part["event_time"] >= pd.Timestamp(cutoff)]
        frames.append(part)

    frame = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=cols)
    return LiveResult(frame=frame, window_start=cutoff, window_end=now, rows_read=rows_read,
                      truncated=trunc_parts > 0, truncated_partitions=trunc_parts,
                      effective_window_start=eff_start, filtered_in_pandas=not ranged,
                      max_rows_per_shard=max_rows_per_shard)


@st.cache_data(ttl=20, show_spinner=False)
def recent_rows(dataset: str, window_min: int = config.DASH_LIVE_WINDOW_MIN,
                max_rows_per_shard: int = config.DASH_MAX_ROWS_PER_SHARD) -> LiveResult:
    if dataset not in config.LIVE_TABLES:
        raise ValueError("Unknown dataset")
    return fetch_live(cassandra_session(), dataset, window_min, max_rows_per_shard)


# ---- history reads ---------------------------------------------------------
def read_table(session, table: str, where: str = "", params=None) -> pd.DataFrame:
    wanted = config.HISTORY_COLUMNS[table]
    cols = _select_columns(session, table, wanted)
    rs = session.execute(SimpleStatement(f"SELECT {', '.join(cols)} FROM {table}{where}", fetch_size=5000), params)
    rows = list(rs)
    if not rows:
        return pd.DataFrame(columns=wanted)
    df = pd.DataFrame.from_records(rows, columns=list(rs.column_names))
    if "service_date" in df:
        df["service_date"] = pd.to_datetime(df["service_date"].astype(str))
    return df


@st.cache_data(ttl=600, show_spinner=False)
def city_daily_delays() -> pd.DataFrame:
    return read_table(cassandra_session(), "city_daily_delays")


@st.cache_data(ttl=600, show_spinner=False)
def route_delays() -> pd.DataFrame:
    return read_table(cassandra_session(), "route_delays")


@st.cache_data(ttl=600, show_spinner=False)
def stop_delays() -> pd.DataFrame:
    return read_table(cassandra_session(), "stop_delays")


def history_table(table: str) -> pd.DataFrame:
    loaders = {"city_daily_delays": city_daily_delays, "route_delays": route_delays,
               "stop_delays": stop_delays}
    return loaders[table]()


@st.cache_data(ttl=600, show_spinner=False)
def route_hours(route: str) -> pd.DataFrame:
    return read_table(cassandra_session(), "route_hour_delays", " WHERE route_short_name=%s", (route,))


@st.cache_data(ttl=600, show_spinner=False)
def _route_daily_all() -> pd.DataFrame:
    return read_table(cassandra_session(), "route_daily_delays")


@st.cache_data(ttl=600, show_spinner=False)
def route_daily(route: str) -> pd.DataFrame:
    session = cassandra_session()
    meta = _table_meta(session, "route_daily_delays")
    if meta is not None and [c.name for c in meta.partition_key] == ["route_short_name"]:
        return read_table(session, "route_daily_delays", " WHERE route_short_name=%s", (route,))
    full = _route_daily_all()  # not partitioned by route: small table, filter in pandas
    return full[full["route_short_name"] == route].reset_index(drop=True) if not full.empty else full


# ---- cache control (per function, never st.cache_data.clear()) ---------------
def clear_live_cache() -> None:
    recent_rows.clear()


def clear_history_cache() -> None:
    for fn in (city_daily_delays, route_delays, stop_delays, route_hours, route_daily, _route_daily_all):
        fn.clear()
