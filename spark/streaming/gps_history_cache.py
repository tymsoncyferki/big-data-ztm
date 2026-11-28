"""Optional, bounded GPS history cache for the single Spark streaming driver.

Cassandra remains the durable source of truth. The cache is rebuilt from
Cassandra on driver start; it only accepts a micro-batch *after* its Cassandra
write returns successfully. Checkpoints and existing serving-table keys are
unchanged. For unusually large or out-of-order batches the caller must use the
original Cassandra read instead of this cache.

Keep this module free of PySpark imports so its window/replay rules can be
verified with ordinary unit tests.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Iterable, Mapping

HISTORY_COLUMNS = (
    "record_id", "trip_id", "side_number", "service_date", "event_time",
    "lat", "lon", "bearing", "route_short_name", "route_type", "feed_version",
)
TRIP_COLUMNS = ("trip_id", "side_number", "service_date")


def utc_epoch(value: datetime) -> int:
    """Epoch of a Spark-collected timestamp, respecting the driver's local TZ.

    PySpark collects TimestampType as naive *local-time* datetime values even
    with spark.sql.session.timeZone=UTC. `timestamp()` correctly reverses that
    conversion; calendar.timegm would silently shift Warsaw observations.
    """
    return int(value.timestamp())


def identity(row: Mapping[str, Any]) -> tuple[Any, ...]:
    return (*(row[k] for k in TRIP_COLUMNS), row["event_time"])


class RollingGpsHistory:
    """Single-writer cache, scoped to the time range required by online features."""

    def __init__(self, history_minutes: int, max_rows: int = 100_000):
        if history_minutes <= 0 or max_rows <= 0:
            raise ValueError("history_minutes and max_rows must be positive")
        self.history_seconds = history_minutes * 60
        self.max_rows = max_rows
        self._rows: dict[tuple[Any, ...], dict[str, Any]] = {}
        self._floor: int | None = None
        self._newest: int | None = None

    @property
    def initialized(self) -> bool:
        return self._floor is not None

    def reset(self) -> None:
        self._rows.clear()
        self._floor = None
        self._newest = None

    def initialize(self, records: Iterable[Mapping[str, Any]], first_epoch: int, last_epoch: int) -> None:
        """Cold-start from a bounded, authoritative Cassandra snapshot."""
        self.reset()
        floor = first_epoch - self.history_seconds
        for raw in records:
            row = dict(raw)
            t = utc_epoch(row["event_time"])
            if floor <= t <= last_epoch:
                self._rows[identity(row)] = row
                if len(self._rows) > self.max_rows:
                    self.reset()
                    raise ValueError("GPS history exceeds configured cache capacity")
        self._floor = floor
        self._newest = last_epoch

    def covers(self, first_epoch: int, last_epoch: int) -> bool:
        """Out-of-order windows older than retained history require Cassandra."""
        return self.initialized and first_epoch - self.history_seconds >= self._floor

    def snapshot(self, current: Iterable[Mapping[str, Any]], first_epoch: int, last_epoch: int) -> list[dict[str, Any]]:
        """Exactly the history rows the old Cassandra semi-join would expose."""
        if not self.covers(first_epoch, last_epoch):
            raise ValueError("Requested time range is older than the cached window")
        keys = {tuple(row[k] for k in TRIP_COLUMNS) for row in current}
        floor = first_epoch - self.history_seconds
        return [row.copy() for row in self._rows.values()
                if tuple(row[k] for k in TRIP_COLUMNS) in keys
                and floor <= utc_epoch(row["event_time"]) <= last_epoch]

    def commit(self, current: Iterable[Mapping[str, Any]], last_epoch: int) -> None:
        """Apply only after Cassandra commit; retrying a batch remains idempotent."""
        if not self.initialized:
            return
        for raw in current:
            row = dict(raw)
            self._rows[identity(row)] = row
        self._newest = max(self._newest, last_epoch)
        # Never claim coverage before the oldest Cassandra row we initially read.
        # Retain an extra two minutes so the first event of a small new batch
        # still has the full rolling context even when its last event is later.
        self._floor = max(self._floor, self._newest - self.history_seconds - 120)
        self._rows = {key: row for key, row in self._rows.items()
                      if utc_epoch(row["event_time"]) >= self._floor}
        if len(self._rows) > self.max_rows:
            # Next batch safely falls back to Cassandra and may initialize again.
            self.reset()
