"""Stage 3 of the 15-minute pipeline: refresh the ML dataset for the most recent days.

Called from spark/batch/run_pipeline.py after cleaning and GTFS enrichment, inside the
SAME Spark application and the SAME batch lock (so it must not take the lock itself).

Cost control: only the last `ML_STAGE_DAYS` UTC days are rebuilt (older partitions are
left untouched), one day at a time, and not more often than every
`ML_STAGE_MIN_INTERVAL_MIN` minutes (default 12 h).
A full or historical rebuild is done by hand: bash scripts/build-ml-dataset.sh
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone

from build_ml_dataset import BuildConfig, build
from ml_common import HDFS, _fs, configure_session, write_text, list_partition_values
from schedule_stops import refresh_schedule_stops

LOG = logging.getLogger("ztm-ml")
MARKER = "/data/enriched/_ml_reports/last_stage_run.json"


def _minutes_since_last_run(spark, base: str) -> float | None:
    _, fs, path = _fs(spark, f"{base}{MARKER}")
    if not fs.exists(path):
        return None
    return (time.time() * 1000 - fs.getFileStatus(path).getModificationTime()) / 60000.0


def _refresh_schedule(spark, base: str, today: str | None) -> None:
    """Refresh timetable; genuine exceptions must reach Airflow."""
    session = configure_session(spark.newSession())
    result = refresh_schedule_stops(session, base, today)
    LOG.info("Stage 3: schedule_stops %s", {d: r["status"] for d, r in result.items()})


def run_ml_stage(spark, base: str = HDFS, today: str | None = None) -> str:
    """Returns 'built', 'skipped' or 'no-data'. Raises on genuine errors."""
    base = base.rstrip("/")
    days = max(1, int(os.getenv("ML_STAGE_DAYS", "2")))
    min_interval = float(os.getenv("ML_STAGE_MIN_INTERVAL_MIN", "720"))

    # Cheap when nothing changed (one partition check per date), so no throttle needed.
    _refresh_schedule(spark, base, today)

    age = _minutes_since_last_run(spark, base)
    if age is not None and age < min_interval:
        LOG.info("Stage 3: ML dataset refreshed %.0f min ago (< %.0f); skipping", age, min_interval)
        return "skipped"

    end = datetime.strptime(today, "%Y-%m-%d").date() if today else datetime.now(timezone.utc).date()
    start = end - timedelta(days=days - 1)
    LOG.info("Stage 3: building ML dataset for %s..%s", start, end)
    # A separate session: same cluster/application, but its own SQL settings.
    ml = configure_session(spark.newSession())
    available = set(list_partition_values(ml, f"{base}/data/cleaned/gps_observations", "date"))
    built = {}
    day = start
    # One day at a time, so the job fits in the container memory limit
    while day <= end:
        if day.isoformat() in available:
            cfg = BuildConfig(base=base, start_date=day.isoformat(), end_date=day.isoformat())
            try:
                stats = build(ml, cfg)
            except SystemExit as exc:
                raise RuntimeError(f"Stage 3 failed for {day}: {exc}") from exc
            built[day.isoformat()] = stats.get("ml_dataset", {}).get("rows")
        else:
            LOG.info("Stage 3: no GPS partition for %s; skipped", day)
        day += timedelta(days=1)

    if not built:
        return "no-data"
    write_text(ml, f"{base}{MARKER}", json.dumps({"finished": time.time(), "rows": built}))
    LOG.info("Stage 3: ML dataset done for %s", sorted(built))
    return "built"
