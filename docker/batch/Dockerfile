# Spark-only container; uses Spark distribution for HDFS/Parquet access.
# Both manual and scheduled jobs use the same Spark distribution.
FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu
USER root
RUN python3 -m pip install --no-cache-dir numpy==1.26.4 scipy==1.13.1
RUN mkdir -p /opt/project /var/lock/ztm && chmod 0777 /var/lock/ztm
# DockerOperator starts one-off containers without Compose bind mounts.
# Embed the same application sources used by the manual batch-runner.
COPY spark/ /opt/project/spark/
COPY scripts/container_scheduler.py /opt/project/scripts/container_scheduler.py
COPY scripts/run-model.sh scripts/run-streaming.sh scripts/run-history.sh /opt/project/scripts/
ENV PYSPARK_PYTHON=python3 PYTHONUNBUFFERED=1
WORKDIR /opt/project
USER spark
CMD ["python3", "-u", "/opt/project/scripts/container_scheduler.py", "--once"]
