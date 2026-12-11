FROM apache/airflow:3.4.0

ARG AIRFLOW_VERSION=3.4.0
COPY requirements.txt /tmp/requirements.txt

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" \
    -r /tmp/requirements.txt \
    pyspark==4.3.0 \
    apache-airflow-providers-standard \
    apache-airflow-providers-databricks
