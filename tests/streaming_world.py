"""Shared helpers for the speed-layer tests. Geometry mirrors tests/conftest.py."""
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DAY = "2026-11-16"
FEED = "2026-11-15-abcdef123456"
N_STOPS, STEP, BASE_LAT, LON = 12, 0.01, 52.10, 21.00
START = datetime(2026, 11, 16, 7, 0, 0)  # 08:00 Warsaw, naive UTC
M_PER_DEG = 111_194.93  # for EARTH_RADIUS_M = 6_371_000


def add_source_paths():
    """Find online.py (override with STREAMING_DIR) and the shared ML modules."""
    found = os.getenv("STREAMING_DIR") or next(
        (str(p.parent) for p in ROOT.rglob("online.py")
         if (p.parent / "gps_history_cache.py").exists()), None)
    if not found:
        raise RuntimeError("online.py not found; set STREAMING_DIR")
    for p in (found, str(ROOT / "spark" / "ml")):
        if p not in sys.path:
            sys.path.insert(0, p)


def epoch(t: datetime) -> int:
    return int(t.replace(tzinfo=timezone.utc).timestamp())


def arrival(k: int) -> datetime:
    """Bus 1001 reaches stop k with a delay of 60 + 10*k seconds."""
    return START + timedelta(seconds=120 * k + 60 + 10 * k)


def lat_at(t: datetime) -> float:
    if t <= arrival(0):
        return BASE_LAT - (arrival(0) - t).total_seconds() * STEP / 130
    k = max(i for i in range(N_STOPS) if arrival(i) <= t)
    if k == N_STOPS - 1:
        return BASE_LAT + k * STEP
    frac = (t - arrival(k)) / (arrival(k + 1) - arrival(k))
    return BASE_LAT + (k + frac) * STEP


def gps(t, rid=None, trip="T1", side="1001", lat=None, lon=LON, day="20261116"):
    """One Kafka GPS message, as a dict matching online.GPS."""
    return {"id": rid or f"r{epoch(t)}", "trip_id": trip, "side_number": side,
            "service_date": day, "timestamp": t.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "lat": lat_at(t) if lat is None else lat, "lon": lon,
            "bearing": 0.0, "ingested_at": None}


def drive(start_s: int, end_s: int, step: int = 30):
    """Pings for bus 1001 between two offsets (seconds) from 08:00 Warsaw."""
    return [gps(START + timedelta(seconds=s)) for s in range(start_s, end_s, step)]
