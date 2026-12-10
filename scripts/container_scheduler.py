#!/usr/bin/env python3
"""One-off Spark batch launcher with a shared filesystem lock.

Airflow owns scheduling and retries. This script only executes one Spark job,
so scheduled and manual runs cannot modify the same HDFS partitions together.
"""

from __future__ import annotations

import argparse
from datetime import datetime
import fcntl
from pathlib import Path
import subprocess
import sys
import time

LOCK = Path('/var/lock/ztm/batch.lock')
SPARK_SUBMIT = '/opt/spark/bin/spark-submit'
PIPELINE = '/opt/project/spark/batch/run_pipeline.py'


def log(message: str) -> None:
    print(f'[{datetime.now().astimezone().isoformat(timespec="seconds")}] {message}', flush=True)


def run_once(dataset: str, archive: str | None = None, force: bool = False,
             skip_ml: bool = False, ml_only: bool = False, wait_lock: bool = False) -> bool:
    LOCK.parent.mkdir(parents=True, exist_ok=True)
    with LOCK.open('a+') as handle:
        attempts = 181 if wait_lock else 1   # 45 minutes maximum
        for attempt in range(attempts):
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if attempt == attempts - 1:
                    log('Shared Spark batch lock busy; no task executed.')
                    return False
                log('Waiting for an existing Spark batch/history/training task...')
                time.sleep(15)
        command = [SPARK_SUBMIT, '--master', 'local[2]', '--driver-memory', '2g', PIPELINE,
                   '--dataset', dataset]
        if skip_ml:
            command.append('--skip-ml')
        if ml_only:
            command.append('--ml-only')
        if archive:
            command.extend(['--archive', archive])
        if force:
            command.append('--force')
        log(f'Starting batch: dataset={dataset}' + (f', archive={archive}' if archive else ''))
        try:
            subprocess.run(command, check=True)
        except subprocess.CalledProcessError as exc:
            log(f'Batch failed (exit status {exc.returncode}).')
            raise
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)
        log('Batch finished successfully.')
        return True


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--once', action='store_true', help='Run a single iteration (default)')
    parser.add_argument('--dataset', choices=['all', 'gps', 'weather', 'air_quality', 'gtfs'], default='all')
    parser.add_argument('--archive', help='Explicit archived GTFS HDFS URI')
    parser.add_argument('--force', action='store_true', help='Rebuild a GTFS archive')
    parser.add_argument('--skip-ml', action='store_true', help='Run only batch cleaning/GTFS')
    parser.add_argument('--ml-only', action='store_true', help='Run only ML Stage 3')
    parser.add_argument('--wait-lock', action='store_true', help='Wait for shared lock (Airflow)')
    args = parser.parse_args()
    if args.archive and args.dataset != 'gtfs':
        parser.error('--archive requires --dataset gtfs')
    if args.force and args.dataset != 'gtfs':
        parser.error('--force requires --dataset gtfs')
    if args.ml_only and (args.dataset != 'all' or args.archive or args.force or args.skip_ml):
        parser.error('--ml-only cannot be combined with dataset maintenance flags')
    try:
        ran = run_once(args.dataset, args.archive, args.force,
                       args.skip_ml, args.ml_only, args.wait_lock)
        # A concurrent manual batch must not be silently counted as success by Airflow.
        return 0 if ran else 75
    except subprocess.CalledProcessError as exc:
        return exc.returncode or 1

if __name__ == '__main__':
    sys.exit(main())
