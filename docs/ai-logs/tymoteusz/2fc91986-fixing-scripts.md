# Integracja ML z aplikacją

Date: 2026-11-20, session id: 2fc91986-b3b3-4498-a3bb-32353be73ca2

## User

siemka, apka od kilku dni zachowuje sie stabilnie i sie nie wywala wiec mozemy chyba dodać tego MLa

**Tool: Bash**

```
{
 "command": "cat /home/tymek/.claude/projects/-home-tymek-personal-big-data-ztm/memory/m2-data-collection.md && git show c862f64 --stat && git show c862f64 && ls -R | grep -v node_modules | head -100",
 "description": "Read memory, ML-skip commit and project layout"
}
```

<details><summary>Result</summary>

```
---
name: m2-data-collection
description: "Milestone 2 status - data collection running on user's other PC since 2026-11-15, planned ~2 months; user's own M2 tasks"
metadata:
  node_type: memory
  type: project
  originSessionId: eb1f1a4e-122e-47c8-a85b-f4379c43f14d
  modified: 2026-11-16T16:45:11.215Z
---

Data collection for Milestone 2 started 2026-11-15 ~21:19 (Europe/Warsaw) on the user's second PC (Ubuntu WSL + Docker Desktop, 16 GB RAM, WSL limit 10 GB, ~1 TB free disk), via `bootstrap.sh --with-data --with-schedule`. Planned to run ~2 months. Known gaps on 2026-11-15 evening (WSL restart, Windows update restart).

Verified on real data 2026-11-15: bearing fix (pmod 0..360), air stations 112 incl. 5 GIOS (string coords fix), weather 16 stations. GPS trip_id matches GTFS trip_id 1:1.

2026-11-16: WSL crashed (HCS_E_CONNECTION_TIMEOUT, likely RAM pressure on 16 GB host), GPS gap from ~12:38 UTC until evening. Recovery needed: NiFi Exited(127) not auto-restarted, corrupted NiFi queues (reset via scripts/reset-nifi.sh), HDFS stuck in safe mode (fsck clean, -safemode leave). Checklist now in README "Recovery after a hard restart". Added heartbeat service (healthchecks.io, HC_DOCKER_URL / HC_DATA_URL) and simulator GPS buffer limit (GPS_BUFFER_MAX_HOURS, SIMULATOR_MEM_LIMIT); simulator rebuild with these not confirmed deployed.

2026-11-16 22:15 second crash analysed (logs in ~/personal/file-transfer repo): Windows host ran out of commit memory (pagefile only ~1 GB, peak 961
... (cut)
```
</details>

**Tool: Bash**

```
{
 "command": "sed -n 1,80p docs/ml-dataset.md && sed -n 20,60p scripts/container_scheduler.py && grep -rn \"skip-ml\\|skip_ml\\|ML_INTERVAL\\|ml_interval\\|hour\" spark/batch/run_pipeline.py | head -30; grep -rn \"skip-ml\" --include=*.sh --include=*.py --include=*.ps1 --include=*.md --include=*.yml . | grep -v \"^./local\"",
 "description": "Inspect ML stage docs and scheduler"
}
```

<details><summary>Result</summary>

```
# ML dataset: delays, features and target

This layer turns the **cleaned** Parquet data into tables a model can learn from.
It reads `/data/cleaned/*`, writes only under `/data/enriched/`.

```text
/data/cleaned/gps_observations, weather_observations, air_quality_observations, gtfs_*
        │  spark/ml/build_ml_dataset.py   (automatic stage of the 15-minute batch, or manual)
        ▼
/data/enriched/stop_visits/date=YYYY-MM-DD/          one row per (trip, vehicle, stop) visit, with its delay
/data/enriched/ml_dataset/date=YYYY-MM-DD/           one row per vehicle per minute: features + target
/data/enriched/_ml_reports/                          JSON reports (counts, baselines) for the project report
```

## Programs and scripts

| Script (`scripts/`) | Python file (`spark/ml/`) | Purpose |
|---|---|---|
| `profile-data.sh` | `profile_data.py` | Read-only data check: rows per day, GTFS feeds, **GPS `trip_id` vs GTFS match rate** |
| `build-ml-dataset.sh` | `build_ml_dataset.py` | Build `stop_visits` and `ml_dataset` (full or date-limited rebuild) |
| `diagnose-delays.sh` | `diagnose_delays.py` | Quality of the estimated delays: distributions, first/last stops, trams vs buses, baselines |
| `show-sample.sh` | `show_sample.py` | Print a few readable rows of `stop_visits` or `ml_dataset` |
| (called by the pipeline) | `ml_stage.py` | Automatic, throttled refresh inside the 15-minute batch |

Shared code: `ml_common.py` (Spark settings, distance, grid, service-day start, HDFS he
... (cut)
```
</details>

## Claude

Wystarczy cofnąć commit `c862f64`, czyli usunąć `--skip-ml` ze schedulera i notkę z dokumentacji.

**Tool: Bash**

```
{
 "command": "git revert --no-commit c862f64 && git reset -q && git diff",
 "description": "Revert the skip-ML change without committing"
}
```

<details><summary>Result</summary>

```
diff --git a/docs/ml-dataset.md b/docs/ml-dataset.md
index 49d4e94..0c5eb06 100644
--- a/docs/ml-dataset.md
+++ b/docs/ml-dataset.md
@@ -46,10 +46,6 @@ that cycle and catches up on the next one.
 
 ## Automatic refresh (part of the normal 15-minute batch)
 
-**Currently disabled:** `scripts/container_scheduler.py` passes `--skip-ml`, to keep the load low on
-the data collection machine. Build the dataset by hand with `bash scripts/build-ml-dataset.sh`.
-Remove `--skip-ml` there to turn the automatic stage back on.
-
 `spark/batch/run_pipeline.py` calls `spark/ml/ml_stage.py` as its last stage (after cleaning and GTFS
 enrichment), inside the same Spark application and the same batch lock. So `bootstrap.sh`,
 `run-scheduled.sh` and the Docker scheduler refresh the ML tables without any extra step.
diff --git a/scripts/container_scheduler.py b/scripts/container_scheduler.py
index ef6042f..30360f5 100755
--- a/scripts/container_scheduler.py
+++ b/scripts/container_scheduler.py
@@ -36,9 +36,7 @@ def run_once(dataset: str, archive: str | None = None, force: bool = False) -> b
             log('Previous batch iteration still running; skipping overlap.')
             return False
         command = [SPARK_SUBMIT, '--master', 'local[2]', '--driver-memory', '2g', PIPELINE,
-                   '--dataset', dataset,
-                   # ML dataset is built by hand for now (scripts/build-ml-dataset.sh)
-                   '--skip-ml']
+                   '--dataset', dataset]
         i
... (cut)
```
</details>

**Tool: Bash**

```
{
 "command": "grep -n \"scheduler\\|/opt/project\\|batch-runner\" docker-compose.yml | head -30; grep -n \"COPY\" docker/batch/Dockerfile",
 "description": "Check how the scheduler gets the code"
}
```

<details><summary>Result</summary>

```
166:  # The scheduler never mounts /var/run/docker.sock.
167:  batch-runner:
173:    command: ["python3", "-u", "/opt/project/scripts/container_scheduler.py", "--once"]
184:      - ./spark:/opt/project/spark:ro
185:      - ./scripts/container_scheduler.py:/opt/project/scripts/container_scheduler.py:ro
192:  batch-scheduler:
193:    profiles: ["scheduler"]
195:    command: ["python3", "-u", "/opt/project/scripts/container_scheduler.py", "--loop"]
206:    profiles: ["scheduler"]
208:    command: ["bash", "/opt/project/scripts/heartbeat.sh"]
217:      - ./scripts/heartbeat.sh:/opt/project/scripts/heartbeat.sh:ro
```
</details>

## Claude

Zrobione: cofnąłem zmiany z commita `c862f64`. Nic nie commitowałem.

- `scripts/container_scheduler.py`: usunąłem `--skip-ml`, więc etap ML znowu odpala się na końcu 15-minutowego batcha. Przelicza ostatnie 2 dni, nie częściej niż raz na godzinę.
- `docs/ml-dataset.md`: usunąłem notkę "Currently disabled".

Na kompie, który zbiera dane, po `git pull` wystarczy zrestartować scheduler. Plik jest podmontowany jako volume, więc nie trzeba przebudowywać obrazu:

```bash
docker compose --profile scheduler restart batch-scheduler
```

Automatyczny etap bierze tylko ostatnie 2 dni. Żeby zbudować całą historię od 15.11, odpal raz ręcznie:

```bash
bash scripts/build-ml-dataset.sh
```

Etap ML idzie w tej samej aplikacji Spark z `--driver-memory 2g`. Na tej maszynie jeszcze go nie odpalaliśmy przy pełnym obciążeniu, więc warto przez pierwsze parę godzin patrzeć na zużycie RAM (`scripts/monitor-docker.sh`) i na logi:

```bash
docker compose logs -f batch-scheduler | grep -i "ml"
```

Jak etap ML się wywali, w logach pojawi się "ML dataset stage failed", ale czyszczenie danych dalej będzie działać.

## User

narazie odpaliłem skrypt do zbudowania całej historii

## Claude

Ok. Póki ten skrypt trzyma lock, scheduler będzie pomijał 15-minutowe cykle i logował "Previous batch iteration still running; skipping overlap.". To normalne, po skończeniu nadrobi zaległości w następnym cyklu. Dane z GPS dalej spływają przez NiFi do HDFS, więc nic nie przepada.

Jak skrypt skończy:

1. Sprawdź, czy wynik wygląda sensownie:
   ```bash
   bash scripts/diagnose-delays.sh
   bash scripts/show-sample.sh ml_dataset 5
   ```
2. Zrestartuj scheduler, żeby wczytał wersję bez `--skip-ml`:
   ```bash
   docker compose --profile scheduler restart batch-scheduler
   ```

Jeśli build potrwa dłużej albo RAM będzie mocno w górze, możesz go przerwać i budować po kawałku, np. `--start-date 2026-11-15 --end-date 2026-11-17`. Każdy zakres nadpisuje tylko swoje partycje `date=`.

## User

jak mowisz ze automatyczny skrypt bierze dane tylko z ostatnich 2 dni i odpala sie co godzine, too rozumiem ze jesli dane np z przed kilku godzin został już przeprocesowane to one zostaną pominięte w następnym przebiegu?

**Tool: Bash**

```
{
 "command": "cat spark/ml/ml_stage.py | head -120",
 "description": "Read the automatic ML stage code"
}
```

<details><summary>Result</summary>

```
"""Stage 3 of the 15-minute pipeline: refresh the ML dataset for the most recent days.

Called from spark/batch/run_pipeline.py after cleaning and GTFS enrichment, inside the
SAME Spark application and the SAME batch lock (so it must not take the lock itself).

Cost control: only the last `ML_STAGE_DAYS` UTC days are rebuilt (older partitions are
left untouched), and not more often than every `ML_STAGE_MIN_INTERVAL_MIN` minutes.
A full or historical rebuild is done by hand: bash scripts/build-ml-dataset.sh
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone

from build_ml_dataset import BuildConfig, build
from ml_common import HDFS, _fs, configure_session, write_text

LOG = logging.getLogger("ztm-ml")
MARKER = "/data/enriched/_ml_reports/last_stage_run.json"


def _minutes_since_last_run(spark, base: str) -> float | None:
    _, fs, path = _fs(spark, f"{base}{MARKER}")
    if not fs.exists(path):
        return None
    return (time.time() * 1000 - fs.getFileStatus(path).getModificationTime()) / 60000.0


def run_ml_stage(spark, base: str = HDFS, today: str | None = None) -> str:
    """Returns 'built', 'skipped' or 'no-data'. Raises on genuine errors."""
    base = base.rstrip("/")
    days = max(1, int(os.getenv("ML_STAGE_DAYS", "2")))
    min_interval = float(os.getenv("ML_STAGE_MIN_INTERVAL_MIN", "60"))

    age = _minutes_since_last_run(spark, base)
    if age is not None and age < m
... (cut)
```
</details>

## Claude

Nie, nie są pomijane. Co godzinę etap bierze dzisiejszy i wczorajszy dzień (UTC) i przelicza je w całości od zera, potem nadpisuje te dwie partycje `date=`. Nie pamięta, które wiersze już przerobił. Zostawia w spokoju tylko dni starsze niż te 2 (`spark/ml/ml_stage.py:44-46`).

Tak jest zrobione celowo, bo świeże wiersze często nie są jeszcze gotowe:

- **Target**: wiersz z 12:00 potrzebuje odczytu z przystanku 10+ minut później. Jeśli tej wizyty jeszcze nie ma w danych, wiersz zostaje bez targetu i dostaje go dopiero przy następnym przeliczeniu.
- **Kursy przez północ**: kurs zaczęty przed północą UTC kończy się już w kolejnym dniu, więc wczorajszą partycję też warto przeliczyć jeszcze raz.
- **Opóźnione dane**: po crashu albo przerwie GPS może dojść później, a pełne przeliczenie to łapie.

Wada jest taka, że każdy przebieg robi do 2 dni pracy, nawet jeśli przybyła tylko godzina danych. Koszt rośnie więc z ilością danych na dzień, a nie z długością zbierania. Przez 2 miesiące nie będzie wolniej, ale każdy przebieg jest cięższy, niż musiałby być. Jeśli będzie za ciężko, można ustawić `ML_STAGE_DAYS=1` albo wydłużyć `ML_STAGE_MIN_INTERVAL_MIN`.

## User

no dobra, rozumiem z tymi opóźnieniami danych. ale to przeciez chyba nie ma potrzeby żeby tak dużo dni było branych?

## Claude

To nie jest aż tyle, jak brzmi. Bierze dzień dzisiejszy i wczorajszy (UTC), a nie 48 godzin wstecz. O 00:30 UTC dzisiejsza partycja ma tylko 30 minut danych, a o 23:30 prawie całą dobę. Średnio wychodzi ok. 1,5 dnia danych na przebieg.

Mniej się nie da, bo przelicza się zawsze całą partycję `date=`, czyli cały dzień. Przy `ML_STAGE_DAYS=1` wczorajszy dzień po północy nie byłby już nigdy przeliczony. Ostatni przebieg przed północą jest gdzieś ok. 23:30, więc wiersze z ostatnich ~30-40 minut każdego dnia zostałyby bez targetu (brak odczytu z przystanku 10+ min później). Kursy przez północ byłyby ucięte, a spóźnione dane z tamtego dnia przepadałyby. Przez 2 miesiące to sporo dziur w danych.

Rozsądniejszy kompromis: brać wczorajszy dzień tylko przez pierwsze kilka godzin po północy UTC, np. do 03:00. Wtedy:
- 00:00–03:00: dzisiaj + wczoraj, czyli tak jak teraz,
- od 03:00: tylko dzisiaj, czyli 0–24 h danych, średnio ok. 12 h.

Przez większość doby każdy przebieg robiłby wtedy jakieś 2–3 razy mniej pracy. Tracilibyśmy tylko dane, które spóźnią się o więcej niż 3 godziny po północy, a takie i tak trzeba dobudować ręcznie przez `build-ml-dataset.sh`, jak przy crashu. To kilka linijek w `ml_stage.py` plus zdanie w docsach. Chcesz, żebym to dodał? Najpierw zobacz, ile trwa jeden przebieg ML w logach po restarcie schedulera. Jeśli to minuta czy dwie raz na godzinę, nie ma po co tego ruszać.

## User

ej odpaliłem tego batcha i dostaję setki taskmemorymanager: failed to allocate a page. batch runner ma zużyte 2.9 z 3gb. zamknąłem go.

**Tool: Bash**

```
{
 "command": "cat scripts/build-ml-dataset.sh; sed -n 150,200p docker-compose.yml; grep -n \"def configure_session\" -A30 spark/ml/ml_common.py; grep -n \"def build\\b\\|def build(\" -A60 spark/ml/build_ml_dataset.py | head -120",
 "description": "Inspect ML build script, compose limits and Spark settings"
}
```

<details><summary>Result</summary>

```
#!/usr/bin/env bash
# Build the ML dataset (stop visits + delays + features + target) from the cleaned data.
# Safe to re-run: the chosen date partitions are replaced, nothing else is touched.
# Waits for the 15-minute cleaning job to finish (shared lock) instead of colliding with it.
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose -f docker-compose.yml --profile analytics run --rm --no-deps \
  batch-runner /opt/spark/bin/spark-submit --master 'local[2]' \
  --driver-memory "${ML_DRIVER_MEMORY:-2g}" \
  /opt/project/spark/ml/build_ml_dataset.py "$@"
# Examples:
#   bash scripts/build-ml-dataset.sh                                  # all available days
#   bash scripts/build-ml-dataset.sh --start-date 2026-11-16 --end-date 2026-11-17
#   bash scripts/build-ml-dataset.sh --horizon-min 15 --stop-radius-m 60
      context: .
      dockerfile: docker/nifi-init/Dockerfile
    image: big-data-ztm-nifi-init:latest
    environment:
      NIFI_API_URL: https://nifi:8443/nifi-api
      NIFI_USERNAME: "${NIFI_USERNAME:?Set NIFI_USERNAME in .env}"
      NIFI_PASSWORD: "${NIFI_PASSWORD:?Set NIFI_PASSWORD in .env}"
    volumes:
      - ./scripts/init-nifi.py:/bootstrap/scripts/init-nifi.py:ro
      - ./nifi/flows:/bootstrap/nifi/flows:ro
    depends_on:
      nifi:
        condition: service_started
    restart: "no"

  # Spark-only image for manual and scheduled batch jobs.
  # The scheduler never mounts /var/run/docker.sock.
  batch-runner:
    profiles: ["analytics"]
    build:

... (cut)
```
</details>

## Claude

Tak się dzieje, bo skrypt bez argumentów przelicza całą historię naraz, czyli 6 dni (15–20.11) w jednym jobie Sparka. Ma tylko `--driver-memory 2g` i `local[2]`, a kontener ma limit 3 GB. "Failed to allocate a page" to Spark, któremu brakuje pamięci na joiny i sortowania. Sam ten komunikat jeszcze nie jest błędem, bo Spark wtedy zrzuca dane na dysk, ale przy 2.9/3 GB był krok od zabicia kontenera przez OOM. Dobrze, że go zamknąłeś.

Najprościej puścić to dzień po dniu. Partycje `date=` są niezależne, a każdy dzień i tak doczytuje kolejny na potrzeby targetu:

```bash
for d in 2026-11-15 2026-11-16 2026-11-17 2026-11-18 2026-11-19; do
  echo "=== $d ==="
  bash scripts/build-ml-dataset.sh --start-date $d --end-date $d || break
done
```

Dzisiejszego dnia nie budujemy, zrobi to scheduler. Przy pierwszym dniu patrz na zużycie pamięci (`docker stats` albo `scripts/monitor-docker.sh`).

Zanim zrestartujesz scheduler z włączonym ML, sprawdź, ile pamięci zjada jeden dzień:
- **Wyraźnie poniżej 3 GB** (np. do 2 GB): można włączać. Automatyczny etap bierze 1–2 dni, ale to dużo mniej niż 6.
- **Pod sam limit**: automatyczny etap też się zadusi, bo w tym samym procesie robi jeszcze cleaning. Wtedy trzeba by zmniejszyć zakres (ten pomysł z braniem wczorajszego dnia tylko do 03:00) albo dać batchowi więcej pamięci. Tego jednak bym unikał po tamtych crashach WSL.

Daj znać, ile wyszło przy jednym dniu.

## User

a możesz zmodyfikować skrypt build ml dataset tak żeby automatycznie robił dzień po dniu a nie naraz?

**Tool: Bash**

```
{
 "command": "grep -n \"def main\" -A60 spark/ml/build_ml_dataset.py; grep -n \"cache\\|persist\\|unpersist\" spark/ml/*.py; grep -n \"def next_day\\|def list_partition_values\" -A3 spark/ml/ml_common.py; grep -n \"stats\\[\" spark/ml/build_ml_dataset.py | tail -15",
 "description": "Read build script main and caching"
}
```

<details><summary>Result</summary>

```
330:def main() -> None:
331-    cfg, args = parse_args()
332-    with BatchLock(timeout_s=args.lock_timeout_min * 60, enabled=not args.no_lock):
333-        spark = build_spark("big-data-ztm-ml-dataset", cfg.base)
334-        try:
335-            stats = build(spark, cfg)
336-        finally:
337-            spark.stop()
338-    print(json.dumps(stats, indent=2, default=str))
339-
340-
341-if __name__ == "__main__":
342-    main()
spark/ml/build_ml_dataset.py:195:        .persist(StorageLevel.MEMORY_AND_DISK)
spark/ml/build_ml_dataset.py:209:    matched = add_motion_features(pings.filter(F.col("route_id").isNotNull())).persist(
spark/ml/build_ml_dataset.py:230:    ).persist(StorageLevel.MEMORY_AND_DISK)
spark/ml/build_ml_dataset.py:264:    final = add_time_features(enriched).select(*ml_columns(cfg.air_params)).persist(
spark/ml/build_ml_dataset.py:287:        frame.unpersist()
147:def list_partition_values(spark: SparkSession, root_uri: str, key: str) -> list[str]:
148-    """Return sorted values of `key=<value>` sub-directories (e.g. date=2026-11-15)."""
149-    _, fs, root = _fs(spark, root_uri)
150-    if not fs.exists(root):
--
176:def next_day(day: str) -> str:
177-    return (date.fromisoformat(day) + timedelta(days=1)).isoformat()
178-
179-
169:    stats["service_dates"] = service_days
170:    stats["feed_by_service_date"] = mapping
202:    stats["pings"] = {k: int(row[k] or 0) for k in ("pings", "with_feed", "with_trip_match")}
203:    LOG.info("Pings: %s", stats["pin
... (cut)
```
</details>

**Tool: Bash**

```
{
 "command": "sed -n 270,300p spark/ml/build_ml_dataset.py; grep -n \"^from\\|^import\\|BuildConfig\\b\" spark/ml/build_ml_dataset.py | head -20; grep -n \"class BuildConfig\" -A6 spark/ml/build_ml_dataset.py",
 "description": "Check report writing and imports"
}
```

<details><summary>Result</summary>

```
mrow = final.agg(
        F.count("*").alias("rows"),
        F.sum(F.col("has_target").cast("int")).alias("rows_with_target"),
        F.sum(F.col("last_delay_s").isNotNull().cast("int")).alias("rows_with_last_delay"),
        F.avg(F.col("weather_missing").cast("double")).alias("share_weather_missing"),
        F.avg(F.col("air_missing").cast("double")).alias("share_air_missing"),
        # Baseline "the delay will not change": the error the ML model has to beat.
        F.avg(F.abs(F.col("target_delay_s") - F.col("last_delay_s"))).alias("baseline_mae_no_change_s"),
        F.avg(F.abs(F.col("target_delay_s"))).alias("baseline_mae_predict_zero_s"),
        *air_nulls,
    ).first()
    stats["ml_dataset"] = {k: (None if v is None else float(v)) for k, v in mrow.asDict().items()}
    LOG.info("ML dataset: %s", stats["ml_dataset"])
    (final.write.mode("overwrite").partitionBy("date")
     .parquet(f"{base}/data/enriched/ml_dataset"))

    for frame in (final, visits, matched, pings):
        frame.unpersist()

    stats["seconds"] = round(time.monotonic() - started, 1)
    stamp = time.strftime("%Y%m%d_%H%M%S")
    write_text(spark, f"{base}/data/enriched/_ml_reports/build_{stamp}.json",
               json.dumps(stats, indent=2, default=str))
    return stats


# --------------------------------------------------------------------------- #
def parse_args(argv=None) -> tuple[BuildConfig, argparse.Namespace]:
    p = argparse.ArgumentParser(description=__doc__, formatter_cla
... (cut)
```
</details>

**Tool: Bash**

```
{
 "command": "sed -n 45,60p spark/ml/build_ml_dataset.py; sed -n 1,15p spark/ml/build_ml_dataset.py",
 "description": "Check imports and module docstring"
}
```

<details><summary>Result</summary>

```
from ml_common import (
    BBOX_LAT,
    BBOX_LON,
    DEFAULT_AIR_PARAMS,
    DEFAULT_DWELL_TOLERANCE_M,
    DEFAULT_CONFIRM_LAG_S,
    DEFAULT_HORIZON_S,
    DEFAULT_HORIZON_TOLERANCE_S,
    DEFAULT_MAX_ABS_DELAY_S,
    DEFAULT_PING_INTERVAL_S,
    DEFAULT_STOP_RADIUS_M,
    HDFS,
    BatchLock,
    build_spark,
    list_partition_values,
    next_day,
"""Build the delay-prediction dataset from the cleaned Parquet data.

Reads   /data/cleaned/{gps,weather,air_quality}_observations, gtfs_* tables
Writes  /data/enriched/stop_visits/date=...   one row per (trip, vehicle, stop) visit with its delay
        /data/enriched/ml_dataset/date=...    one row per vehicle per `--ping-interval-s`
                                              with features and the future target
        /data/enriched/_ml_reports/build_*.json   counts for the report

Run (inside the Spark container):
    bash scripts/build-ml-dataset.sh --start-date 2026-11-16 --end-date 2026-11-17

Re-running a date range replaces exactly those date partitions (idempotent).
See docs/ml-dataset.md for the definitions of every column.
"""
```
</details>

**Tool: Edit**

```
{
 "replace_all": false,
 "file_path": "/home/tymek/personal/big-data-ztm/spark/ml/build_ml_dataset.py",
 "old_string": "        spark = build_spark(\"big-data-ztm-ml-dataset\", cfg.base)\n        try:\n            stats = build(spark, cfg)\n        finally:\n            spark.stop()\n    print(json.dumps(stats, indent=2, default=str))",
 "new_string": "        spark = build_spark(\"big-data-ztm-ml-dataset\", cfg.base)\n        try:\n            available = list_partition_values(spark, f\"{cfg.base}/data/cleaned/gps_observations\", \"date\")\n            start = cfg.start_date or (available[0] if available else \"\")\n            end = cfg.end_date or (available[-1] if available else \"\")\n            days = [d for d in available if start <= d <= end]\n            if not days:\n                raise SystemExit(f\"No cleaned GPS partitions between {start} and {end}. Available: {available}\")\n            # One day at a time, so the job fits in the container memory limit\n            all_stats = {}\n            for day in days:\n                LOG.info(\"Building day %s (%d/%d)\", day, days.index(day) + 1, len(days))\n                try:\n                    all_stats[day] = build(spark, replace(cfg, start_date=day, end_date=day))\n                except SystemExit as exc:\n                    # e.g. no GTFS feed for that day; skip it, the other days are still useful\n                    LOG.warning(\"Day %s not built: %s\", day, exc)\n                    all_stats[day] = {\
... (cut)
```

**Tool: Bash**

```
{
 "command": "sed -i 's/^from dataclasses import asdict, dataclass, field$/from dataclasses import asdict, dataclass, field, replace/' spark/ml/build_ml_dataset.py && grep -n \"^from dataclasses\\|^LOG\" spark/ml/build_ml_dataset.py && python3 -m py_compile spark/ml/build_ml_dataset.py && echo ok",
 "description": "Add replace import and check syntax"
}
```

<details><summary>Result</summary>

```
The file /home/tymek/personal/big-data-ztm/spark/ml/build_ml_dataset.py has been updated successfully.
```
</details>

<details><summary>Result</summary>

```
22:from dataclasses import asdict, dataclass, field, replace
65:LOG = logging.getLogger("ztm-ml")
ok
[This command modified 1 file you've previously read: spark/ml/build_ml_dataset.py. Call Read before editing.]
```
</details>

**Tool: Bash**

```
{
 "command": "grep -rln \"build_ml_dataset\" tests/ ; sed -i 's|^Re-running a date range replaces exactly those `date=` partitions (idempotent).|The build goes one day at a time (one Spark job per `date=`), so a long history does not run out of memory.\\nRe-running a date range replaces exactly those `date=` partitions (idempotent).|' docs/ml-dataset.md && sed -n 40,46p docs/ml-dataset.md && git diff --stat",
 "description": "Check tests, add a doc note, show diff stats"
}
```

<details><summary>Result</summary>

```
tests/test_ml_pipeline.py
`--confirm-lag-s 30`, `--air-params PM10,PM2.5,NO2`, `--feed-version <v>` (force one GTFS feed), `--no-lock`.

The build goes one day at a time (one Spark job per `date=`), so a long history does not run out of memory.
Re-running a date range replaces exactly those `date=` partitions (idempotent). All scripts take the
same lock as the 15-minute cleaning scheduler, so they never read partitions while cleaning rewrites
them: if cleaning is running, the job waits (up to 45 min); if the job is running, the scheduler skips
that cycle and catches up on the next one.
 docs/ml-dataset.md           |  1 +
 spark/ml/build_ml_dataset.py | 21 ++++++++++++++++++---
 2 files changed, 19 insertions(+), 3 deletions(-)
```
</details>

**Tool: Bash**

```
{
 "command": "grep -n \"main\\|build(\" tests/test_ml_pipeline.py | head; timeout 300 python3 -m pytest -q tests/test_ml_pipeline.py 2>&1 | tail -5",
 "description": "Run the ML pipeline tests"
}
```

<details><summary>Result</summary>

```
11:    stats = build(spark, BuildConfig(base=lake, start_date="2026-11-16", end_date="2026-11-16"))
78:    build(spark, BuildConfig(base=lake, start_date="2026-11-16", end_date="2026-11-16"))
/usr/bin/python3: No module named pytest
```
</details>

## Claude

Zmieniłem `spark/ml/build_ml_dataset.py`: `main()` sam liczy listę dostępnych dni w zakresie i woła `build()` osobno dla każdego dnia, w jednej sesji Sparka. Dzięki temu po każdym dniu zwalnia cache i pamięć nie rośnie z liczbą dni. Do `docs/ml-dataset.md` dopisałem o tym jedno zdanie.

- Wywołanie się nie zmienia. `bash scripts/build-ml-dataset.sh` bez argumentów robi teraz całą historię dzień po dniu, a z `--start-date/--end-date` dzień po dniu w tym zakresie.
- Jeśli jakiś dzień się nie zbuduje, np. bo żaden feed GTFS go nie pokrywa, w logach będzie "Day ... not built" i skrypt idzie dalej z kolejnymi dniami. Błąd Sparka, np. OOM, dalej przerywa cały skrypt.
- Każdy dzień zapisuje własny raport `build_*.json` w `_ml_reports`.
- Automatyczny etap w batchu się nie zmienia. Woła `build()` bezpośrednio, więc dalej bierze 2 dni naraz.

Sprawdziłem tylko składnię. Testy w `tests/test_ml_pipeline.py` wołają `build()` bezpośrednio, więc ta zmiana ich nie dotyczy, a i tak nie dało się ich tu odpalić (brak pytesta). Pierwszy prawdziwy test będzie u Ciebie, po pullu na kompie do zbierania danych:

```bash
bash scripts/build-ml-dataset.sh
```

Patrz przy pierwszym dniu na `docker stats`. Jeśli jeden dzień też dobija do 3 GB, trzeba będzie zmniejszyć obciążenie w samym jobie, a nie tylko dzielić na dni.

## User

jeszcze jedno. czy ten skrypt jakkolwiek sprawdza co zostało już przetworzone? chodzi mi o to że jak powiedzmy za mieisac sie cos wywali i bede chciał nadrobić ostatnie kilka dni i puszcze ten skrypt to on zrobi tylko te dni w których są braki.

## Claude

Nie, skrypt nic takiego nie sprawdza. Bez argumentów przelicza od nowa wszystkie dni z `cleaned/gps_observations`, więc za miesiąc byłoby to ok. 45 dni roboty zamiast kilku.

Na nadrabianie po awarii podaj po prostu zakres, który chcesz przeliczyć:

```bash
bash scripts/build-ml-dataset.sh --start-date 2026-12-18 --end-date 2026-12-20
```

Przy awarii zwykle i tak wiesz, od kiedy coś nie działało, bo widać to w logach i healthchecks.io.

Automatyczne sprawdzanie "co już jest" byłoby mylące z jednego powodu: po crashu partycja dnia zwykle istnieje, tylko jest niepełna. Przykład: etap ML przeliczył 18.12 o 10:00, o 12:00 wszystko padło, a potem GPS z tego dnia doszedł z opóźnieniem. Partycja `date=2026-12-18` jest, ale brakuje w niej popołudnia. Flaga typu `--missing-only`, która pomija dni z istniejącą partycją, ominęłaby akurat ten dzień, który najbardziej trzeba przeliczyć. Zadziałałaby tylko wtedy, gdy etap ML w ogóle nie chodził przez parę dni, a w takiej sytuacji i tak łatwo podać daty ręcznie.

Dlatego bym tego nie dodawał. Jeśli jednak chcesz taką flagę, to kilka linijek i mogę dopisać.

## User

fairs. ale dodaj może opcję o której ostatnio mówiliśmy to znaczy że dzień poprzedni jest odpalany tylko w godzinach 0:00-3:00

**Tool: Bash**

```
{
 "command": "grep -rn \"ML_STAGE_DAYS\\|run_ml_stage\\|today=\" --include=*.py --include=*.md --include=*.yml --include=*.sh . | grep -v \"^./local\"",
 "description": "Find uses of ML_STAGE_DAYS and run_ml_stage"
}
```

<details><summary>Result</summary>

```
spark/ml/ml_stage.py:6:Cost control: only the last `ML_STAGE_DAYS` UTC days are rebuilt (older partitions are
spark/ml/ml_stage.py:33:def run_ml_stage(spark, base: str = HDFS, today: str | None = None) -> str:
spark/ml/ml_stage.py:36:    days = max(1, int(os.getenv("ML_STAGE_DAYS", "2")))
docs/ml-dataset.md:54:* Only the last `ML_STAGE_DAYS` (default 2) UTC days are rebuilt, and at most every
spark/batch/run_pipeline.py:103:                from ml_stage import run_ml_stage
spark/batch/run_pipeline.py:104:                run_ml_stage(spark) 
README.md:25:last 2 UTC days and at most once an hour (`ML_STAGE_DAYS`,
```
</details>

## Claude

Zastępuję `ML_STAGE_DAYS` nową zasadą w `ml_stage.py` i poprawiam opis w docsach i README.

**Tool: Bash**

```
{
 "command": "sed -n 20,30p README.md",
 "description": "Read README fragment about ML stage"
}
```

<details><summary>Result</summary>

```
the delay 10 minutes ahead as the target (`ml_dataset`). Code is in
   `spark/ml/`; definitions are in [docs/ml-dataset.md](docs/ml-dataset.md).

All three stages run in every full batch cycle, and the optional Docker
scheduler runs subsequent cycles every 15 minutes. Stage 3 rebuilds only the
last 2 UTC days and at most once an hour (`ML_STAGE_DAYS`,
`ML_STAGE_MIN_INTERVAL_MIN`); a failure there is logged and never fails the
cleaning stages. Use `bash scripts/build-ml-dataset.sh` for a full or
historical rebuild. Historical statistics, model training, Spark Structured
Streaming and Cassandra are planned, not implemented.
```
</details>

**Tool: Bash**

```
{
 "command": "python3 - <<'EOF'\nfrom pathlib import Path\n\ndef sub(path, old, new):\n    p = Path(path); s = p.read_text()\n    assert s.count(old) == 1, (path, old)\n    p.write_text(s.replace(old, new))\n\nsub(\"spark/ml/ml_stage.py\",\n\"\"\"Cost control: only the last `ML_STAGE_DAYS` UTC days are rebuilt (older partitions are\nleft untouched), and not more often than every `ML_STAGE_MIN_INTERVAL_MIN` minutes.\"\"\",\n\"\"\"Cost control: only today (UTC) is rebuilt, plus yesterday during the first\n`ML_STAGE_YESTERDAY_UNTIL_H` hours after midnight UTC (older partitions are left untouched),\nand not more often than every `ML_STAGE_MIN_INTERVAL_MIN` minutes.\"\"\")\n\nsub(\"spark/ml/ml_stage.py\",\n\"\"\"def run_ml_stage(spark, base: str = HDFS, today: str | None = None) -> str:\n    \\\"\\\"\\\"Returns 'built', 'skipped' or 'no-data'. Raises on genuine errors.\\\"\\\"\\\"\n    base = base.rstrip(\"/\")\n    days = max(1, int(os.getenv(\"ML_STAGE_DAYS\", \"2\")))\n\"\"\",\n\"\"\"def run_ml_stage(spark, base: str = HDFS, now: datetime | None = None) -> str:\n    \\\"\\\"\\\"Returns 'built', 'skipped' or 'no-data'. Raises on genuine errors.\\\"\\\"\\\"\n    base = base.rstrip(\"/\")\n    yesterday_until_h = int(os.getenv(\"ML_STAGE_YESTERDAY_UNTIL_H\", \"3\"))\n\"\"\")\n\nsub(\"spark/ml/ml_stage.py\",\n\"\"\"    end = datetime.strptime(today, \"%Y-%m-%d\").date() if today else datetime.now(timezone.utc).date()\n    start = end - timedelta(days=days - 1)\n\"\"\",\n\"\"\"    
... (cut)
```

<details><summary>Result</summary>

```
def run_ml_stage(spark, base: str = HDFS, now: datetime | None = None) -> str:
    """Returns 'built', 'skipped' or 'no-data'. Raises on genuine errors."""
    base = base.rstrip("/")
    yesterday_until_h = int(os.getenv("ML_STAGE_YESTERDAY_UNTIL_H", "3"))
    min_interval = float(os.getenv("ML_STAGE_MIN_INTERVAL_MIN", "60"))

    age = _minutes_since_last_run(spark, base)
    if age is not None and age < min_interval:
        LOG.info("Stage 3: ML dataset refreshed %.0f min ago (< %.0f); skipping", age, min_interval)
        return "skipped"

    now = now or datetime.now(timezone.utc)
    end = now.date()
    # Yesterday still gets late targets (trips over midnight, visits 10+ min later)
    # and late data, so it is rebuilt only in the first hours after midnight
    start = end - timedelta(days=1) if now.hour < yesterday_until_h else end
    cfg = BuildConfig(base=base, start_date=start.isoformat(), end_date=end.isoformat())

* Only today (UTC) is rebuilt, plus yesterday during the first `ML_STAGE_YESTERDAY_UNTIL_H`
  (default 3) hours after midnight UTC, so the end of yesterday still gets its targets. At most every
  `ML_STAGE_MIN_INTERVAL_MIN` (default 60) minutes (a marker file
  `/data/enriched/_ml_reports/last_stage_run.json` records the last success); older partitions are left alone.
  To change the defaults, pass the variables to the container, e.g. add
  `ML_STAGE_MIN_INTERVAL_MIN: "${ML_STAGE_MIN_INTERVAL_MIN:-60}"` to the `batch_environment` block of
  `docker-c
... (cut)
```
</details>

**Tool: Bash**

```
{
 "command": "sed -i 's/so the end of yesterday still gets its targets. At most every$/so the end of yesterday still gets its targets. It runs at most every/' docs/ml-dataset.md && git diff --stat",
 "description": "Fix doc wording and show diff stats"
}
```

<details><summary>Result</summary>

```
README.md            |  6 +++---
 docs/ml-dataset.md   |  3 ++-
 spark/ml/ml_stage.py | 16 ++++++++++------
 3 files changed, 15 insertions(+), 10 deletions(-)
```
</details>

## Claude

Dodałem to. Automatyczny etap ML w `spark/ml/ml_stage.py` przelicza teraz:

- **00:00–03:00 UTC**: dzisiaj i wczoraj, czyli tak jak było,
- **od 03:00 UTC**: tylko dzisiaj.

Godzinę ustawia nowa zmienna `ML_STAGE_YESTERDAY_UNTIL_H` (domyślnie 3). Zastąpiła `ML_STAGE_DAYS`, bo ta stała się zbędna. Opis poprawiłem w `docs/ml-dataset.md` i w `README.md`. Sprawdziłem tylko składnię, prawdziwy test będzie u Ciebie po pullu.

Uwaga na strefę czasową. Partycje `date=` są w UTC, więc te 3 godziny w Warszawie to teraz (zimą) 01:00–04:00, a latem 02:00–05:00.

Plik jest podmontowany jako volume, więc wystarczy restart schedulera:

```bash
docker compose --profile scheduler restart batch-scheduler
```

W logach o 03:00+ UTC powinno być `Stage 3: building ML dataset for 2026-11-20..2026-11-20`, czyli jeden dzień zamiast dwóch.

## User

memory jest na styk (2,8/3gb) ale zbudowało mi dzień pierwszy, zobaczymy jak dalej to bedzie iść. a jeszcze sie zastanawiam czy nie lepiej żeby ten ML dało sie odtwarzać dla konkretnych godzin? typu że jest odpalany co godzinę i bierze 2/3 godzinh w tył

## Claude

Da się, ale to większa przebudowa niż wygląda. Zanim w to wejdziemy, jedna rzecz o tym "na styk".

**2,8/3 GB to w dużej mierze normalne.** Spark w trybie local trzyma wszystko w jednym JVM z heapem 2 GB (`--driver-memory 2g`). Doliczając pamięć poza heapem i workery Pythona, wychodzi ok. 2,6–2,9 GB. JVM bierze cały heap, jaki dostanie, i nie oddaje go systemowi, więc przy pół dnia danych pokazałby pewnie podobną liczbę. To, że dzień się zbudował bez zabicia kontenera, jest ważniejsze niż sam odczyt z `docker stats`. "Failed to allocate a page" oznacza tylko, że Spark zrzuca dane na dysk. Jest wolniej, ale działa.

**Co trzeba by zmienić przy budowaniu po godzinach:**
- Partycje musiałyby być `date=/hour=`, a nie samo `date=`. Overwrite podmienia całe partycje, więc dziś nie da się nadpisać kawałka dnia. To zmienia układ danych: trzeba przebudować historię i poprawić skrypty, które czytają `ml_dataset`/`stop_visits` (diagnose, show-sample, profile, przyszły trening).
- Nie wystarczy czytać tych 2–3 godzin. Opóźnienie i cechy liczy się w ramach całego kursu (np. `last_delay_s`, okna po poprzednich pingach), a kurs trwa nawet 1–2 h. Do tego target potrzebuje danych 10+ min do przodu. Każdy przebieg czytałby więc np. 5 h, żeby zapisać 3.
- Trzeba uważać, żeby wiersze na granicy godzin wychodziły tak samo jak przy budowie całego dnia.

Efekt: każdy przebieg czytałby ok. 5 h danych zamiast 0–24 h. Pamięć byłaby stała przez całą dobę, a nie rosła do wieczora.

**Moja rada:** na razie tego nie robić i sprawdzić najgorszy przypadek obecnego rozwiązania, czyli przebieg ok. 22–23 UTC, kiedy "dzisiaj" ma prawie pełną dobę danych. Jest jeszcze gorzej niż przy ręcznym buildzie, bo w tym samym JVM chwilę wcześniej szedł cleaning. Jeśli ten przebieg przejdzie, a pełny dzień właśnie przeszedł ręcznie, to przebudowa nic nie daje poza ryzykiem. Jeśli zacznie się wywalać (w logach "ML dataset stage failed" albo kontener zabity przez OOM), wtedy przejście na godziny ma sens i mogę to zrobić.

Sprawdzisz jutro rano?

```bash
docker compose logs --since 24h batch-scheduler | grep -E "Stage 3|ML dataset|OOM|Killed"
```

## User

dobra, zostawmy dzienne przebiegi

**Tool: Bash**

```
{
 "command": "cd /home/tymek/.claude/projects/-home-tymek-personal-big-data-ztm/memory && python3 - <<'EOF'\nfrom pathlib import Path\np = Path(\"m2-data-collection.md\"); s = p.read_text()\ns = s.replace(\"\\nUser's own M2 tasks:\", \"\"\"\n2026-11-20: ML stage re-enabled in scheduler (--skip-ml removed). Manual build-ml-dataset now goes one day at a time (full 6-day run hit \"TaskMemoryManager failed to allocate a page\", 2.9/3 GB). Auto stage now rebuilds only today UTC, plus yesterday before ML_STAGE_YESTERDAY_UNTIL_H (default 3) UTC; ML_STAGE_DAYS removed. One day builds at ~2.8/3 GB (mostly the 2g JVM heap). User decided to keep daily partitions (hour-based rebuild discussed and rejected unless the ~22-23 UTC run starts failing).\n\nUser's own M2 tasks:\"\"\")\ns = s.replace(\"modified: 2026-11-16T16:45:11.215Z\", \"modified: 2026-11-20T12:00:00.000Z\")\np.write_text(s)\nEOF\ngrep -n \"2026-11-20\" m2-data-collection.md | head -3",
 "description": "Update project memory with ML stage status"
}
```

<details><summary>Result</summary>

```
8:  modified: 2026-11-20T12:00:00.000Z
20:2026-11-20: ML stage re-enabled in scheduler (--skip-ml removed). Manual build-ml-dataset now goes one day at a time (full 6-day run hit "TaskMemoryManager failed to allocate a page", 2.9/3 GB). Auto stage now rebuilds only today UTC, plus yesterday before ML_STAGE_YESTERDAY_UNTIL_H (default 3) UTC; ML_STAGE_DAYS removed. One day builds at ~2.8/3 GB (mostly the 2g JVM heap). User decided to keep daily partitions (hour-based rebuild discussed and rejected unless the ~22-23 UTC run starts failing).
Shell cwd was reset to /home/tymek/personal/big-data-ztm
```
</details>

## Claude

Ok, zostają przebiegi dzienne. Dzisiejsze zmiany czekają na Twój commit:

- `spark/ml/ml_stage.py`, `docs/ml-dataset.md`, `README.md`: wczorajszy dzień jest przeliczany tylko do 03:00 UTC.
- `spark/ml/build_ml_dataset.py` i dopisek w docsach: ręczny build idzie dzień po dniu. Ten jest już chyba wypchnięty, skoro build u Ciebie szedł dzień po dniu.
- Usunięcie `--skip-ml` z schedulera, jeśli jeszcze go nie commitowałeś.

Jutro zerknij na logi z przebiegu ok. 22–23 UTC, czyli 23–24 w Warszawie. Jeśli tam zacznie padać, wracamy do pomysłu z godzinami. Zapisałem sobie w pamięci projektu, na czym stanęło.

## User

dobra, przebieg sie zakonczył, chyba się udało

## Claude

To dobrze. "Chyba" warto zamienić na pewność, więc sprawdź trzy rzeczy:

1. **Czy żaden dzień nie został pominięty.** Na końcu skrypt wypisuje JSON z wynikiem dla każdego dnia. Szukaj tam `"error"`, a w logach `Day ... not built`. Jeśli wszystkie dni mają `ml_dataset` z liczbą `rows`, jest ok.
2. **Czy dane mają sens:**
   ```bash
   bash scripts/diagnose-delays.sh
   bash scripts/show-sample.sh ml_dataset 5
   ```
   Opóźnienia powinny być w większości w przedziale od kilku minut na minusie do kilkunastu na plusie. `rows_with_target` powinno stanowić większość wierszy, a `baseline_mae_no_change_s` powinno być wyraźnie mniejsze niż `baseline_mae_predict_zero_s`.
3. **Restart schedulera**, jeśli jeszcze go nie robiłeś, żeby wczytał wersję z ML i z nowym oknem 03:00:
   ```bash
   docker compose --profile scheduler restart batch-scheduler
   ```

Jak chcesz, wklej wynik z `diagnose-delays.sh`, to rzucę okiem, czy liczby wyglądają rozsądnie. Przydadzą się też do raportu przy opisie datasetu.

## User

mam takie dane delays_s p5 -58, p25 6, p50 74, p75 195, p95 659, p99 1300. co oznacza px?

## Claude

`pX` to percentyl X: wartość, poniżej której jest X% wszystkich obserwacji. Tutaj są to opóźnienia na przystankach w sekundach. Plus znaczy spóźniony, minus znaczy przed czasem.

| | wartość | znaczenie |
|---|---|---|
| p5 | -58 s | 5% odjazdów było ok. 1 min lub więcej przed czasem |
| p25 | 6 s | ćwierć odjazdów praktycznie punktualnie lub wcześniej |
| p50 | 74 s | mediana: połowa pojazdów spóźniona mniej niż ok. 1,2 min |
| p75 | 195 s | 75% spóźnionych mniej niż ok. 3,3 min |
| p95 | 659 s | tylko 5% spóźnionych ponad ok. 11 min |
| p99 | 1300 s | 1% spóźnionych ponad ok. 22 min (korki, awarie) |

Wygląda to sensownie jak na komunikację miejską w Warszawie. Większość kursów jest bliska rozkładowi, z lekkim przesunięciem w stronę spóźnień. Jest też długi ogon dużych opóźnień: p99 jest ok. 17 razy większe niż mediana. Ujemne wartości, czyli odjazdy przed czasem, też są normalne, tylko jest ich mniej.

Do raportu przyda się taki wniosek: rozkład jest mocno prawoskośny, więc lepiej podawać medianę i percentyle niż średnią, bo średnią zawyżają te rzadkie, duże opóźnienia. Przy modelu to samo przemawia za MAE zamiast MSE, bo MSE mocno karałoby te kilka 20-minutowych przypadków.

## User

kurna tak kminię czy nie warto podbić okresu budowania ml dataset do np co 12h? bo po co co 1h budowac to smao

## Claude

Masz rację, że co godzinę to przesada. Nikt nie czyta `ml_dataset` na bieżąco, model będzie trenowany offline na zebranej historii. Samo podbicie `ML_STAGE_MIN_INTERVAL_MIN` do 720 by jednak nie zadziałało, z dwóch powodów:

- Throttle liczy czas od ostatniego udanego przebiegu, więc godzina przebiegu by się przesuwała. Gdyby wypadły np. o 08:00 i 20:00 UTC, żaden nie trafiłby w okno 00:00–03:00. Końcówka każdego dnia (20:00–24:00) nigdy nie zostałaby przeliczona i zostałaby bez danych albo bez targetów.
- Przebieg za dnia i tak buduje niepełny dzień, więc robi pracę, którą później trzeba powtórzyć.

**Lepsza opcja: raz dziennie, po 03:00 UTC, budować cały wczorajszy dzień.** Wtedy:
- każdy dzień jest liczony dokładnie raz i to już kompletny: wszystkie targety, kursy przez północ, spóźnione dane,
- obciążenie to jeden przebieg na dobę zamiast 24, a przecież pierwotnie chodziło o odciążenie tej maszyny,
- odpada cała logika z oknem 00:00–03:00 i z throttlingiem co godzinę.

Wada: dzisiejsze dane trafiają do `ml_dataset` dopiero jutro, ale do treningu to bez znaczenia.

W kodzie to prosta zmiana. Etap sprawdza w pliku z markerem, czy wczorajszy dzień jest już zbudowany. Jeśli nie, a jest po 03:00 UTC, buduje go, a jeśli tak, pomija przebieg. Pozostałe przebiegi w ciągu dnia od razu się kończą. Zamieniłbym tym obecną logikę, nie dokładał obok. Robić?

## User

dobra, ale w sumie jak w pierwotnych ustawieniach (bez zmieniania na 0-3) dam ml days 2 i run co 12 godzin, to ktorys z nich na pewno pokryje dzien poprzedni, prawda? a gdyby cos na chwile stanęło w ktoryms przebiegu, to nastepny nadrobi. bo jeden przebieg to mało bezpiecznie mam wrazęnie

## Claude

Tak, dobrze kminisz. Przy `ML_STAGE_DAYS=2` i przebiegu co 12 h:

- **Pokrycie**: przebiegi wypadają co ok. 12–12,5 h (throttle 12 h plus czekanie na najbliższy 15-minutowy cykl). W każdej dobie UTC wypada więc co najmniej jeden, a zwykle dwa. Każdy przebieg w dniu D+1 przelicza cały dzień D, już kompletny. Każdy dzień jest więc przeliczony 1–2 razy po swoim końcu, niezależnie od tego, jak godziny się przesuną.
- **Awarie**: jest nawet lepiej, niż myślisz. Marker zapisuje się tylko po udanym przebiegu, więc jak przebieg padnie, kolejny 15-minutowy cykl od razu próbuje jeszcze raz, a nie dopiero po 12 h. Dziura zostanie dopiero przy przestoju dłuższym niż ok. doba, a wtedy i tak trzeba nadrobić ręcznie.

Jedna rzecz do poprawy: pamięć. Przebieg pod koniec dnia bierze wczoraj (pełny) i dzisiaj (prawie pełny), czyli ok. 2 dni danych w jednym jobie. Do tego w tym samym JVM chwilę wcześniej szedł cleaning. Ręcznie jeden dzień ledwo się mieścił (2,8/3 GB), a przy 6 dniach naraz sypało błędami. Dlatego etap automatyczny też powinien iść dzień po dniu, tak jak teraz ręczny build.

Czyli zmiany byłyby takie:
1. Cofam okno 00:00–03:00, wraca `ML_STAGE_DAYS` (domyślnie 2).
2. Domyślne `ML_STAGE_MIN_INTERVAL_MIN` zmieniam z 60 na 720.
3. W `ml_stage.py` budowanie po jednym dniu w pętli.
4. Poprawiam opis w docsach i README.

Robić?

## User

tak

**Tool: Bash**

```
{
 "command": "git status --short && git diff HEAD --stat && sed -n 1,70p spark/ml/ml_stage.py",
 "description": "Check working tree and current ml_stage.py"
}
```

<details><summary>Result</summary>

```
M README.md
 M docs/ml-dataset.md
 M spark/ml/ml_stage.py
?? scripts/monitor-docker.sh
?? scripts/monitor-windows.ps1
 README.md            |  6 +++---
 docs/ml-dataset.md   |  3 ++-
 spark/ml/ml_stage.py | 16 ++++++++++------
 3 files changed, 15 insertions(+), 10 deletions(-)
"""Stage 3 of the 15-minute pipeline: refresh the ML dataset for the most recent days.

Called from spark/batch/run_pipeline.py after cleaning and GTFS enrichment, inside the
SAME Spark application and the SAME batch lock (so it must not take the lock itself).

Cost control: only today (UTC) is rebuilt, plus yesterday during the first
`ML_STAGE_YESTERDAY_UNTIL_H` hours after midnight UTC (older partitions are left untouched),
and not more often than every `ML_STAGE_MIN_INTERVAL_MIN` minutes.
A full or historical rebuild is done by hand: bash scripts/build-ml-dataset.sh
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone

from build_ml_dataset import BuildConfig, build
from ml_common import HDFS, _fs, configure_session, write_text

LOG = logging.getLogger("ztm-ml")
MARKER = "/data/enriched/_ml_reports/last_stage_run.json"


def _minutes_since_last_run(spark, base: str) -> float | None:
    _, fs, path = _fs(spark, f"{base}{MARKER}")
    if not fs.exists(path):
        return None
    return (time.time() * 1000 - fs.getFileStatus(path).getModificationTime()) / 60000.0


def run_ml_stage(spark, base: str = HDFS, now: 
... (cut)
```
</details>

## Claude

Najpierw cofam niezacommitowaną zmianę z oknem 00:00–03:00. Jest tylko w tych trzech plikach, więc wracają do wersji z HEAD.

**Tool: Bash**

```
{
 "command": "git diff docs/ml-dataset.md README.md | grep \"^[-+]\" | grep -v \"^+++\\|^---\" && git checkout -- spark/ml/ml_stage.py docs/ml-dataset.md README.md && sed -n 30,62p spark/ml/ml_stage.py",
 "description": "Confirm and revert the 0-3 window change"
}
```

<details><summary>Result</summary>

```
-scheduler runs subsequent cycles every 15 minutes. Stage 3 rebuilds only the
-last 2 UTC days and at most once an hour (`ML_STAGE_DAYS`,
-`ML_STAGE_MIN_INTERVAL_MIN`); a failure there is logged and never fails the
+scheduler runs subsequent cycles every 15 minutes. Stage 3 rebuilds only
+today (plus yesterday until 03:00 UTC) and at most once an hour
+(`ML_STAGE_YESTERDAY_UNTIL_H`, `ML_STAGE_MIN_INTERVAL_MIN`); a failure there is logged and never fails the
-* Only the last `ML_STAGE_DAYS` (default 2) UTC days are rebuilt, and at most every
+* Only today (UTC) is rebuilt, plus yesterday during the first `ML_STAGE_YESTERDAY_UNTIL_H`
+  (default 3) hours after midnight UTC, so the end of yesterday still gets its targets. It runs at most every
    return (time.time() * 1000 - fs.getFileStatus(path).getModificationTime()) / 60000.0


def run_ml_stage(spark, base: str = HDFS, today: str | None = None) -> str:
    """Returns 'built', 'skipped' or 'no-data'. Raises on genuine errors."""
    base = base.rstrip("/")
    days = max(1, int(os.getenv("ML_STAGE_DAYS", "2")))
    min_interval = float(os.getenv("ML_STAGE_MIN_INTERVAL_MIN", "60"))

    age = _minutes_since_last_run(spark, base)
    if age is not None and age < min_interval:
        LOG.info("Stage 3: ML dataset refreshed %.0f min ago (< %.0f); skipping", age, min_interval)
        return "skipped"

    end = datetime.strptime(today, "%Y-%m-%d").date() if today else datetime.now(timezone.utc).date()
    start = end - timedelt
... (cut)
```
</details>

## Claude

Teraz pętla po dniach i interwał 720 min.

**Tool: Bash**

```
{
 "command": "python3 - <<'EOF'\nfrom pathlib import Path\n\ndef sub(path, old, new):\n    p = Path(path); s = p.read_text()\n    assert s.count(old) == 1, (path, old)\n    p.write_text(s.replace(old, new))\n\nf = \"spark/ml/ml_stage.py\"\nsub(f, \"\"\"left untouched), and not more often than every `ML_STAGE_MIN_INTERVAL_MIN` minutes.\"\"\",\n\"\"\"left untouched), one day at a time, and not more often than every\n`ML_STAGE_MIN_INTERVAL_MIN` minutes (default 12 h).\"\"\")\nsub(f, '''    min_interval = float(os.getenv(\"ML_STAGE_MIN_INTERVAL_MIN\", \"60\"))''',\n'''    min_interval = float(os.getenv(\"ML_STAGE_MIN_INTERVAL_MIN\", \"720\"))''')\nsub(f, '''    cfg = BuildConfig(base=base, start_date=start.isoformat(), end_date=end.isoformat())\n\n    LOG.info(\"Stage 3: building ML dataset for %s..%s\", cfg.start_date, cfg.end_date)\n    # A separate session: same cluster/application, but its own SQL settings.\n    ml = configure_session(spark.newSession())\n    try:\n        stats = build(ml, cfg)\n    except SystemExit as exc:      # build() uses SystemExit for \"nothing to do yet\"\n        LOG.warning(\"Stage 3: ML dataset not built: %s\", exc)\n        return \"no-data\"\n    write_text(ml, f\"{base}{MARKER}\", json.dumps({\"finished\": time.time(), \"dates\": [cfg.start_date, cfg.end_date],\n                                                  \"rows\": stats.get(\"ml_dataset\", {}).get(\"rows\")}))\n    LOG.info(\"Stage 3: ML dataset done in %ss\", stats.get(\"seconds\"))\n
... (cut)
```

<details><summary>Result</summary>

```
ok
docs/ml-dataset.md:39:`--dwell-tolerance-m 10`, `--ping-interval-s 60`, `--horizon-min 10`, `--horizon-tolerance-s 300`,
docs/ml-dataset.md:60:* Because of the throttle, the ML tables change about once an hour even though cleaning runs every
docs/ml-dataset.md:140:The tests build a tiny synthetic city (one trip, 12 stops, a bus with a *known* delay of `60 + 10·k` s at
```
</details>

**Tool: Bash**

```
{
 "command": "sed -n 52,66p docs/ml-dataset.md",
 "description": "Read the throttle paragraph in docs"
}
```

<details><summary>Result</summary>

```
`run-scheduled.sh` and the Docker scheduler refresh the ML tables without any extra step.

* Only the last `ML_STAGE_DAYS` (default 2) UTC days are rebuilt, one day at a time, and at most every
  `ML_STAGE_MIN_INTERVAL_MIN` (default 720, i.e. 12 h) minutes (a marker file
  `/data/enriched/_ml_reports/last_stage_run.json` records the last success); older partitions are left alone.
  To change the defaults, pass the variables to the container, e.g. add
  `ML_STAGE_MIN_INTERVAL_MIN: "${ML_STAGE_MIN_INTERVAL_MIN:-720}"` to the `batch_environment` block of
  `docker-compose.yml` and set the value in `.env`.
* Because of the throttle, the ML tables change about once an hour even though cleaning runs every
  15 minutes. The newest rows have no target yet (it needs a stop visit 10+ minutes later) and get it
  on the next rebuild.
* The first run after installation only covers the last 2 days: run `bash scripts/build-ml-dataset.sh`
  once to build the full history.
* A failure in this stage is logged ("ML dataset stage failed") and does **not** fail the cleaning cycle.
```
</details>

**Tool: Bash**

```
{
 "command": "python3 - <<'EOF'\nfrom pathlib import Path\np = Path(\"docs/ml-dataset.md\"); s = p.read_text()\nold = \"\"\"* Because of the throttle, the ML tables change about once an hour even though cleaning runs every\n  15 minutes. The newest rows have no target yet (it needs a stop visit 10+ minutes later) and get it\n  on the next rebuild.\"\"\"\nnew = \"\"\"* Because of the throttle, the ML tables change about twice a day even though cleaning runs every\n  15 minutes. The newest rows have no target yet (it needs a stop visit 10+ minutes later) and get it\n  on the next rebuild. With 2 days and 12 hours, every UTC day is rebuilt at least once after it has\n  ended, so it ends up complete. If a run fails, no marker is written and the next 15-minute cycle\n  tries again.\"\"\"\nassert s.count(old) == 1\np.write_text(s.replace(old, new))\nEOF\ngit diff --stat",
 "description": "Update throttle note in docs"
}
```

<details><summary>Result</summary>

```
README.md            |  2 +-
 docs/ml-dataset.md   | 12 +++++++-----
 spark/ml/ml_stage.py | 31 +++++++++++++++++++------------
 3 files changed, 27 insertions(+), 18 deletions(-)
```
</details>

**Tool: Bash**

```
{
 "command": "cd /home/tymek/.claude/projects/-home-tymek-personal-big-data-ztm/memory && python3 - <<'EOF'\nfrom pathlib import Path\np = Path(\"m2-data-collection.md\"); s = p.read_text()\nold = \"Auto stage now rebuilds only today UTC, plus yesterday before ML_STAGE_YESTERDAY_UNTIL_H (default 3) UTC; ML_STAGE_DAYS removed.\"\nnew = \"Auto stage (ml_stage.py): ML_STAGE_DAYS=2, one day at a time, ML_STAGE_MIN_INTERVAL_MIN default 720 (12 h); a 00-03 UTC yesterday-window idea was tried and reverted.\"\nassert old in s\np.write_text(s.replace(old, new))\nEOF",
 "description": "Update project memory with final ML stage setup"
}
```

<details><summary>Result</summary>

```
Shell cwd was reset to /home/tymek/personal/big-data-ztm
```
</details>

## Claude

Zrobione, zmiany czekają na Twój commit:

- **`spark/ml/ml_stage.py`**: cofnąłem okno 00:00–03:00 i wróciło `ML_STAGE_DAYS` (domyślnie 2). Domyślne `ML_STAGE_MIN_INTERVAL_MIN` to teraz 720 min, czyli 12 h. Etap buduje dni po kolei, każdy w osobnym jobie. Jeśli jeden dzień nie ma danych, np. tuż po północy, drugi i tak się zbuduje. Marker zapisuje się tylko wtedy, gdy zbudował się co najmniej jeden dzień, więc po awarii kolejny 15-minutowy cykl od razu próbuje jeszcze raz.
- **`docs/ml-dataset.md`, `README.md`**: opis poprawiony (12 h, dzień po dniu, dlaczego każdy dzień kończy się kompletny).

Sprawdziłem tylko składnię. Po pullu na kompie do zbierania danych:

```bash
docker compose --profile scheduler restart batch-scheduler
```

Uwaga: marker z ostatniego przebiegu już istnieje, więc kolejny przebieg ML ruszy dopiero 12 h po nim. Jeśli chcesz go zobaczyć od razu, usuń marker:

```bash
docker compose exec namenode hdfs dfs -rm /data/enriched/_ml_reports/last_stage_run.json
```

W logach powinieneś wtedy zobaczyć `Stage 3: building ML dataset for <wczoraj>..<dzisiaj>`, potem dwa buildy po kolei i `Stage 3: ML dataset done for [...]`.

## User

jak usune marker w przy najblizzszym batchy ruszy ten budowanie datasetu, tak?

**Tool: Bash**

```
{
 "command": "grep -n \"dataset\" scripts/container_scheduler.py | sed -n 1,20p; sed -n 95,110p spark/batch/run_pipeline.py",
 "description": "Check scheduler dataset arg and ML stage condition"
}
```

<details><summary>Result</summary>

```
30:def run_once(dataset: str, archive: str | None = None, force: bool = False) -> bool:
39:                   '--dataset', dataset]
44:        log(f'Starting batch: dataset={dataset}' + (f', archive={archive}' if archive else ''))
60:    parser.add_argument('--dataset', choices=['all', 'gps', 'weather', 'air_quality', 'gtfs'], default='all')
64:    if args.loop and (args.once or args.dataset != 'all' or args.archive or args.force):
66:    if args.archive and args.dataset != 'gtfs':
67:        parser.error('--archive requires --dataset gtfs')
68:    if args.force and args.dataset != 'gtfs':
69:        parser.error('--force requires --dataset gtfs')
72:            run_once(args.dataset, args.archive, args.force)
        if args.dataset in ("all", "gtfs"):
            run_gtfs(spark, args.archive, args.force)
            # Mandatory second stage of the normal full batch cycle.
            enrich_gtfs(spark, force=args.force)
        if args.dataset == "all" and not args.skip_ml:                                  
            # Final stage: ML dataset. It must never fail the cleaning cycle above.
            sys.path.append(str(LocalPath(__file__).resolve().parents[1] / "ml"))
            try:
                from ml_stage import run_ml_stage
                run_ml_stage(spark) 
            except Exception:   
                LOG.exception("ML dataset stage failed; cleaned data is not affected")
    finally:
        spark.stop()
```
</details>

## Claude

Tak. Bez markera etap nie ma od czego liczyć 12 h, więc najbliższy 15-minutowy batch po cleaningu od razu zbuduje wczoraj i dzisiaj. Muszą być spełnione dwa warunki:

1. **Scheduler zrestartowany po pullu.** Kod jest podmontowany, ale proces z pętlą chodzi od dawna. Bez restartu działałby stary `container_scheduler.py` z `--skip-ml`, jeśli go wtedy nie restartowałeś, i etap ML w ogóle by nie ruszył.
2. **Nic nie trzyma locka.** Jeśli w tym momencie leci np. ręczny `build-ml-dataset.sh`, scheduler pominie cykl i spróbuje w następnym.

Kolejność:

```bash
docker compose --profile scheduler restart batch-scheduler
docker compose exec namenode hdfs dfs -rm /data/enriched/_ml_reports/last_stage_run.json
docker compose logs -f batch-scheduler | grep -E "Stage 3|ML dataset"
```

Przy najbliższym kwadransie (:00, :15, :30, :45) najpierw pójdzie cleaning, potem `Stage 3: building ML dataset for ...`. Taki cykl potrwa dłużej niż zwykle, bo dochodzą 2 buildy po kolei. Jeśli przekroczy 15 minut, scheduler po prostu pominie jeden cykl, co jest w porządku.

## User

/data/enriched/_ml_reports/last_stage_run.json - no such file

## Claude

To nic złego, nawet lepiej: marker tworzy tylko automatyczny etap w schedulerze, ręczny `build-ml-dataset.sh` go nie zapisuje. Brak pliku znaczy, że etap ML w schedulerze ani razu nie przeszedł z sukcesem. Najbliższy batch i tak ruszy z budowaniem, więc nie trzeba nic usuwać.

Najpewniej scheduler nie był restartowany po usunięciu `--skip-ml`, więc ML dalej był pomijany. Możliwe też, że etap ruszył, ale się wywalił. Sprawdzisz to tak:

```bash
docker compose logs --since 24h batch-scheduler | grep -E "Stage 3|ML dataset|skip"
```

- **Pusto**: etap w ogóle nie startował, czyli brakowało restartu.
- **`ML dataset stage failed`** ze stack trace: wklej mi go.

W obu przypadkach dalej robisz to samo: restart schedulera i obserwacja logów.

```bash
docker compose --profile scheduler restart batch-scheduler
docker compose logs -f batch-scheduler | grep -E "Stage 3|ML dataset"
```

## User

jeden log: 8:30 previous batch iteration still running; skipping over lap.

**Tool: Bash**

```
{
 "command": "grep -n \"basicConfig\\|getLogger\\|setLevel\" spark/batch/run_pipeline.py spark/ml/ml_stage.py spark/ml/ml_common.py | head",
 "description": "Check logging config so Stage 3 lines show up"
}
```

<details><summary>Result</summary>

```
spark/ml/ml_stage.py:23:LOG = logging.getLogger("ztm-ml")
spark/batch/run_pipeline.py:30:LOG = logging.getLogger("ztm-pipeline")
spark/batch/run_pipeline.py:31:logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
spark/ml/ml_common.py:23:LOG = logging.getLogger("ztm-ml")
```
</details>

## Claude

Ten log jest w porządku. O 8:30 Twój ręczny build trzymał lock, więc scheduler pominął ten cykl, tak jak powinien.

Ważniejsze jest to, że w logach nie ma ani jednej linii `Stage 3`. Pipeline loguje na poziomie INFO, więc gdyby etap ML choć raz wystartował, byłoby tam przynajmniej `Stage 3: building ML dataset for ...`. Scheduler dalej chodzi więc na starym kodzie z `--skip-ml`, bo nie był restartowany po zmianie.

Wystarczy restart:

```bash
docker compose --profile scheduler restart batch-scheduler
docker compose logs -f batch-scheduler | grep -E "Stage 3|ML dataset"
```

Przy najbliższym kwadransie powinieneś zobaczyć `Stage 3: building ML dataset for 2026-11-19..2026-11-20`, potem dwa buildy i `Stage 3: ML dataset done for [...]`. Przy okazji patrz na `docker stats`, bo to pierwszy raz, kiedy ML idzie w tym samym JVM co cleaning.

## User

zrobiLem restart juz wczesniej

## Claude

W takim razie coś innego blokuje etap ML. Trzeba sprawdzić, co faktycznie widzi kontener, a nie zgadywać. Wklej mi wynik tych komend:

```bash
# 1. Czy kontener widzi wersję bez --skip-ml i z nowym ml_stage
docker compose exec batch-scheduler grep -n "skip-ml" /opt/project/scripts/container_scheduler.py
docker compose exec batch-scheduler grep -n "720" /opt/project/spark/ml/ml_stage.py

# 2. Kiedy kontener wystartował
docker compose ps batch-scheduler

# 3. Co robiły ostatnie cykle (bez filtra po ML)
docker compose logs --since 6h batch-scheduler | grep -E "Starting batch|Batch finished|Batch failed|Stage|skipping"
```

Jak czytać wyniki:
- **(1) pokazuje `--skip-ml` albo nie znajduje `720`**: kontener widzi stary plik. Albo kod nie był pullnięty przed restartem, albo Docker trzyma starą wersję pliku podmontowanego pojedynczo, bo git podmienia plik na nowy. Wtedy pomoże `docker compose --profile scheduler up -d --force-recreate batch-scheduler`.
- **(3) nie ma żadnego `Batch finished` po restarcie**: jeszcze żaden pełny cykl się nie skończył albo cykle padają przed etapem ML (`Batch failed`).
- **(3) jest `Batch finished`, ale bez `Stage`**: to już dziwne, wtedy przejrzymy pełny log jednego cyklu.

## User

poczekaj ale czemu zakładasz ze cos teraz blokuje etap ML?

## Claude

Słusznie, za szybko to założyłem. Wnioskowałem tylko z tego, że w logach z 24 h nie ma żadnej linii `Stage 3`. To jeszcze nie znaczy, że coś blokuje etap ML. Są niewinne wyjaśnienia, np.:

- od restartu po prostu nie skończył się jeszcze żaden pełny cykl, bo przez dłuższy czas lock trzymał Twój ręczny build całej historii,
- restart był niedawno i najbliższy kwadrans jeszcze nie minął.

Najprościej poczekać na najbliższy cykl i obejrzeć jego log w całości, bez filtrowania:

```bash
docker compose logs -f --since 10m batch-scheduler
```

Jeśli po `Starting batch` przejdzie cleaning, a potem pojawi się `Stage 3: building ML dataset for ...`, to wszystko gra i nie ma czego diagnozować. Dopiero gdy cykl skończy się bez żadnej linii `Stage 3`, wracamy do komend z poprzedniej wiadomości.

## User

no tak, zrestartowałem do 2 minuty temu. dopiero za 7 minut bedzie pełna godzina na btacha

## Claude

To wszystko jasne. Nic nie jest zablokowane, po prostu od restartu nie minął jeszcze żaden cykl. Poczekaj te 7 minut i odpal:

```bash
docker compose logs -f --since 10m batch-scheduler
```

Oczekiwana kolejność:
1. `Starting batch: dataset=all`
2. cleaning (gps, weather, air_quality, gtfs)
3. `Stage 3: building ML dataset for 2026-11-19..2026-11-20`
4. dwa buildy po kolei
5. `Stage 3: ML dataset done for [...]`
6. `Batch finished successfully.`

Ten cykl potrwa dłużej niż zwykle, bo dochodzą 2 buildy. Jeśli kolejny kwadrans wypadnie w trakcie, zobaczysz `skipping overlap`, co jest normalne. Patrz przy tym na `docker stats`, bo to pierwszy raz, kiedy ML idzie w tym samym JVM co cleaning.

## User

zakonczylo siepomyslne. zuzycie ram bylo 99% z tych 3gb, ale normalnie dizen pod niu sie przerobilo i mam ze stage 3
  ml dataset done for 19-11 20-11

**Tool: Bash**

```
{
 "command": "cd /home/tymek/.claude/projects/-home-tymek-personal-big-data-ztm/memory && python3 - <<'EOF'\nfrom pathlib import Path\np = Path(\"m2-data-collection.md\"); s = p.read_text()\nold = \"a 00-03 UTC yesterday-window idea was tried and reverted.\"\nnew = old + \" First auto run 2026-11-20 succeeded (built 11-19 and 11-20), batch-scheduler peaked at ~99% of its 3 GB limit; watch for exit status 137 (OOM kill).\"\nassert old in s\np.write_text(s.replace(old, new))\nEOF",
 "description": "Record first successful auto ML run in memory"
}
```

<details><summary>Result</summary>

```
Shell cwd was reset to /home/tymek/personal/big-data-ztm
```
</details>

## Claude

Czyli działa: oba dni się zbudowały, marker jest zapisany i kolejny przebieg ML będzie za ok. 12 h.

Te 99% RAM to w większości JVM, który zajmuje cały przydzielony heap. Kontener nie został zabity, więc wszystko się zmieściło. Zapas jest jednak mały, więc przez kilka dni warto patrzeć na jedną rzecz:

```bash
docker compose logs --since 24h batch-scheduler | grep -E "Batch failed|ML dataset stage failed"
```

- **`Batch failed (exit status 137)`**: kontener zabity przez OOM. To najgorszy przypadek. Marker się wtedy nie zapisze, więc scheduler co 15 minut próbowałby od nowa i za każdym razem padał. Cleaning jest zapisany przed etapem ML, więc dane nie przepadną, ale trzeba będzie zareagować: dać batchowi więcej pamięci albo zmniejszyć to, co robi ML.
- **`ML dataset stage failed`**: wyjątek w samym etapie ML, cleaning nienaruszony. Wtedy wklej mi stack trace.

Jeśli przez parę dni nic z tego się nie pojawi, można to zostawić. Zapisałem sobie w pamięci projektu, na czym stanęło.

## User

mam batch finished succesfully

## Claude

Czyli cały cykl przeszedł: cleaning, etap ML i zamknięcie batcha. ML jest włączony i działa automatycznie.

Na koniec do commitu masz zmiany w `spark/ml/ml_stage.py`, `docs/ml-dataset.md` i `README.md` (przebiegi co 12 h, dzień po dniu). Przez najbliższe dni zaglądaj czasem do logów, czy nie ma `Batch failed` albo `ML dataset stage failed`.

## User

to juz dawno jest spushowane i serwis dziala z tymi zmianami

## Claude

Racja, nie zauważyłem tego. Skoro serwis działa już na tych zmianach, wszystko jest na swoim miejscu i nic tu nie zostało do zrobienia.