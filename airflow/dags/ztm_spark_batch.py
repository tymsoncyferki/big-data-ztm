"""Quarter-hour Spark batch via DockerOperator (Airflow 3.4).

The job is the existing one-off Spark runner. No Python scheduling loop remains.
Jobs start on the same Compose network and share the existing batch_lock volume.
"""

from datetime import datetime, timedelta, timezone

from airflow.sdk import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount


with DAG(
    dag_id="ztm_spark_batch",
    description="ZTM Raw -> Cleaned -> Enriched incremental Spark job",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["ztm", "batch", "spark"],
) as dag:
    spark_batch = DockerOperator(
        task_id="spark_batch",
        image="big-data-ztm-batch:latest",
        command=[
            "python3", "-u", "/opt/project/scripts/container_scheduler.py",
            "--once", "--dataset", "all", "--skip-ml", "--wait-lock",
        ],
        docker_url="unix://var/run/docker.sock",
        network_mode="big-data-ztm_default",
        mounts=[Mount(source="big-data-ztm_batch_lock", target="/var/lock/ztm", type="volume")],
        mount_tmp_dir=False,
        environment={
            "PYSPARK_PYTHON": "python3",
            "PYTHONUNBUFFERED": "1",
            "SPARK_LOCAL_HOSTNAME": "localhost",
            "HDFS_BASE": "hdfs://namenode:8020",
            "SPARK_LOCALITY_WAIT": "0s",
            "SPARK_SCHEDULER_DEBUG": "0",
            "TZ": "Europe/Warsaw",
        },
        mem_limit="3g",
        cpus=2.0,
        force_pull=False,
        auto_remove="force",
        do_xcom_push=False,
    )

    ml_refresh = DockerOperator(
        task_id="ml_refresh",
        image="big-data-ztm-batch:latest",
        command=["python3", "-u", "/opt/project/scripts/container_scheduler.py", "--once", "--ml-only", "--wait-lock"],
        docker_url="unix://var/run/docker.sock",
        network_mode="big-data-ztm_default",
        mounts=[Mount(source="big-data-ztm_batch_lock", target="/var/lock/ztm", type="volume")],
        mount_tmp_dir=False,
        environment={
            "PYSPARK_PYTHON": "python3", "PYTHONUNBUFFERED": "1",
            "SPARK_LOCAL_HOSTNAME": "localhost", "HDFS_BASE": "hdfs://namenode:8020",
            "TZ": "Europe/Warsaw",
        },
        mem_limit="3g",
        cpus=2.0,
        force_pull=False,
        auto_remove="force",
        do_xcom_push=False,
    )
    spark_batch >> ml_refresh
