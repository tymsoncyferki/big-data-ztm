# Fixed Airflow version and Docker provider, installed once at image build time.
FROM apache/airflow:3.4.0-python3.12
RUN pip install --no-cache-dir \
    "apache-airflow==3.4.0" \
    "apache-airflow-providers-docker==4.5.6"
