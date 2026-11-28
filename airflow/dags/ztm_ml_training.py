"""Daily retraining of real delay predictions; pause until data is ready.

Uses the existing Spark image, not a new permanently running service.
Smoke-test mock training is intentionally a manual command to avoid synthetic
models being silently activated by a production-like scheduled DAG.
"""
from datetime import datetime, timedelta, timezone
import os

from airflow.sdk import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount


with DAG(
    dag_id="ztm_model_retraining",
    description="Train and activate a REAL Spark ML model from HDFS ml_dataset",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="0 3 * * *",  # Daily at 04:00 Warsaw during winter
    catchup=False,
    is_paused_upon_creation=True,  # unpause only when real labelled data exists
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=10)},
    tags=["ztm", "ml", "training"],
) as dag:
    train_model = DockerOperator(
        task_id="train_model",
        image="big-data-ztm-batch:latest",
        command=["bash", "-c", "exec bash /opt/project/scripts/run-model.sh --mode real --activate"],
        docker_url="unix://var/run/docker.sock",
        network_mode="big-data-ztm_default",
        mounts=[Mount(source="big-data-ztm_batch_lock", target="/var/lock/ztm", type="volume")],
        mount_tmp_dir=False,
        environment={"PYSPARK_PYTHON": "python3", "PYTHONUNBUFFERED": "1",
                     "SPARK_LOCAL_HOSTNAME": "localhost", "HDFS_BASE": "hdfs://namenode:8020",
                     "TZ": "Europe/Warsaw", "MODEL_MAX_ROWS": os.getenv("MODEL_MAX_ROWS", "100000")},
        mem_limit="3g",
        cpus=2.0,
        force_pull=False,
        auto_remove="force",
        do_xcom_push=False,
    )
