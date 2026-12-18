ARG AIRFLOW_BASE_IMAGE=docker.io/apache/airflow:3.4.0
FROM ${AIRFLOW_BASE_IMAGE}

USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

USER airflow
RUN pip install --no-cache-dir pyspark==4.3.0
