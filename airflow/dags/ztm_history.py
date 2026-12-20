"""Daily HDFS stop_visits -> partial sums in HDFS -> Cassandra history tables."""
from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount


with DAG(
    dag_id="ztm_history_aggregation",
    description="Recompute last 2 service days and publish history tables",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="30 4 * * *",  # 04:30 UTC, the service day ends ~04:00 local time
    catchup=False,
    is_paused_upon_creation=True,  # unpause after stop_visits + Cassandra are ready
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["ztm", "history", "spark"],
) as dag:
    load_history = DockerOperator(
        task_id="load_history",
        image="big-data-ztm-batch:latest",
        command=["bash", "-c", "exec bash /opt/project/scripts/run-history.sh --window-days 28"],
        docker_url="unix://var/run/docker.sock",
        network_mode="big-data-ztm_default",
        mounts=[Mount(source="big-data-ztm_batch_lock", target="/var/lock/ztm", type="volume")],
        mount_tmp_dir=False,
        environment={"PYSPARK_PYTHON": "python3", "PYTHONUNBUFFERED": "1",
                     "SPARK_LOCAL_HOSTNAME": "localhost", "HDFS_BASE": "hdfs://namenode:8020",
                     "CASSANDRA_HOST": "cassandra", "TZ": "Europe/Warsaw"},
        mem_limit="3g",
        cpus=2.0,
        force_pull=False,
        auto_remove="force",
        do_xcom_push=False,
    )
