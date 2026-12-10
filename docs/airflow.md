# Apache Airflow scheduling for ZTM

## Scope

The former Python `--loop` scheduler has been replaced by Apache Airflow 3.4.0
(`LocalExecutor`, PostgreSQL metadata database). **Spark remains in `local[2]`
mode.** Airflow orchestrates existing one-off Spark batch jobs; it does not run
Spark executors itself or alter NiFi, Kafka, HDFS, the Raw/Cleaned/Enriched
layout, GTFS processing, or ML feature generation.

`airflow/dags/ztm_spark_batch.py` defines the recurring batch DAG. Additional
DAGs run daily training and route history after their initial manual unpause:

| Property | Value |
| --- | --- |
| DAG ID | `ztm_spark_batch` |
| Interval | `*/15 * * * *` (UTC quarter hours; also Warsaw quarter hours) |
| Missed schedules | `catchup=False`, no automatic backlog replay |
| Overlapping scheduled runs | `max_active_runs=1` |
| Task retry | 2 retries after failure, 2-minute delay |
| Tasks | `spark_batch` → `ml_refresh` (independent retry/error status) |
| Execution | `DockerOperator` starts `big-data-ztm-batch:latest` |
| Network | `big-data-ztm_default`, HDFS URI `hdfs://namenode:8020` |
| Shared lock | Docker volume `big-data-ztm_batch_lock` |
| Spark resources | `--master local[2]`, `--driver-memory 2g`, container limit 3 GB |

The Spark image includes a snapshot of `spark/` and the existing one-shot
launcher. The launcher retains the `fcntl.flock` lock, preventing a manual batch
from writing the same HDFS partitions during a scheduled job. A lock conflict
returns exit code 75, so Airflow never marks an unexecuted job as successful.

## Initial setup (WSL2 / Linux)

1. Ensure the existing project works with `bash scripts/bootstrap.sh` and
   Docker Desktop / Docker daemon is running.
2. Copy `.env.example` to `.env` if needed. Keep all previous values. Add **two
   new values** as random secrets (do not commit `.env`):

   ```bash
   openssl rand -hex 32  # AIRFLOW_DB_PASSWORD
   openssl rand -hex 32  # AIRFLOW_JWT_SECRET (different value)
   ```

   Use the generated strings in `.env`:

   ```dotenv
   AIRFLOW_DB_PASSWORD=<first generated hex string>
   AIRFLOW_JWT_SECRET=<second generated hex string>
   ```

3. Run `bash scripts/start-schedule.sh`. It builds the Spark/Airflow images,
   stops a leftover previous `batch-scheduler` container, detects the local
   Docker socket group ID, migrates the PostgreSQL metadata DB and starts the
   Airflow API server, DAG processor and scheduler. The existing `heartbeat`
   service is also started. This does **not** create a second Spark cluster.
4. Open <http://localhost:8080> and log in as **admin**. On first startup,
   the SimpleAuthManager generates a random password in a persistent file:

   ```bash
   docker compose --profile orchestration exec airflow-api-server \
     cat /opt/airflow/simple_auth_manager_passwords.json.generated
   ```

   The credentials are for **local development only**. The API binds to
   `127.0.0.1:8080` on the host. When connecting remotely, use an SSH tunnel or
   another authenticated, private access mechanism.
5. Find DAG `ztm_spark_batch`, verify it is unpaused, and optionally trigger a
   run manually through the UI. It schedules automatically at quarter hours.

For one-command bootstrap after configuring Airflow secrets:

```bash
bash scripts/bootstrap.sh --with-data --with-schedule
```

On Windows PowerShell, the corresponding commands are:

```powershell
.\scripts\bootstrap.ps1 -WithData -WithSchedule
.\scripts\start-schedule.ps1
```

On a native Windows Docker setup, you might need to set `DOCKER_GID` to the
numeric group ID of `/var/run/docker.sock` in `.env`. The WSL2 shell script
calculates the correct ID automatically. Airflow cannot launch Docker jobs
unless its scheduler can access that socket.

## Verification and troubleshooting

```bash
# Show Airflow components and dependencies.
docker compose --profile orchestration ps -a

# Scheduler, API-server, and DAG processor logs.
docker compose --profile orchestration logs -f --tail=100 \
  airflow-scheduler airflow-api-server airflow-dag-processor

# Check DAG parsing (command may take a few seconds).
docker compose --profile orchestration exec airflow-dag-processor \
  airflow dags list

# Confirm the batch image is present on the Docker daemon.
docker image inspect big-data-ztm-batch:latest

# Run a manual batch using the existing method (same shared lock).
bash scripts/run-scheduled.sh

# Stop scheduling while keeping HDFS, Kafka and NiFi alive.
bash scripts/stop-schedule.sh
```

**After modifying Python code in `spark/`, rebuild** using
`docker compose --profile analytics build batch-runner`. Airflow's
`DockerOperator` runs from the prebuilt image. Manual `batch-runner` commands
still bind-mount the live source code, so a rebuild is needed for the two modes
to use the same code revision.

**After changing `.env` password values, avoid changing the PostgreSQL password
without updating the existing database user's password.** The database data
persists in the named volume. Don't run `docker compose down -v`: this removes
HDFS, NiFi, Kafka **and Airflow metadata** volumes.

**After a crash:** Docker restarts the Airflow services (`restart:
unless-stopped`) and PostgreSQL preserves the task history. If a Spark container
was already running when Airflow failed, it may continue until completion. The
shared file lock prevents overlap with a retried job. Airflow retries failures
according to DAG settings but does not resume partial Spark work from the
instruction that failed. The existing HDFS manifests govern reprocessing.

**Operational caveats:** `DockerOperator` requires mounting the Docker socket
into `airflow-scheduler`. Access to that socket carries privileges comparable
to host root and must be restricted to trusted users. The SimpleAuthManager is
not a production-grade identity solution. For multi-host scaling, use a
suitable executor and remote container runtime instead of assuming this local
DockerOperator setup runs across hosts automatically.

**Resource usage:** Airflow adds PostgreSQL, API server, scheduler and DAG
processor processes; it consumes additional RAM beyond the current Spark,
Kafka, HDFS and NiFi containers.

## Additional DAGs

- `ztm_model_retraining`: every day at 03:00 UTC (= 04:00 Warsaw in winter),
  one retry after 10 min. Initially paused. Builds a new GBT model from HDFS
  and activates it only if the quality gate passes. Uses the same lock as batch.
- `ztm_history_aggregation`: every day at 04:30 UTC, two retries after 5 min;
  initially paused. Reads `stop_visits` under the same lock, aggregates by GTFS
  `service_date`, and writes to Cassandra.

`ml_refresh` checks the 12-hour ML dataset throttle but independently refreshes
versioned `schedule_stops` whenever relevant feed data changes. Skipped stages
are not errors. Any *real* exception in either stage fails the Airflow task.

Training and history jobs acquire the shared `batch.lock`. Scheduled batch
jobs wait on it instead of launching competing Spark drivers.
