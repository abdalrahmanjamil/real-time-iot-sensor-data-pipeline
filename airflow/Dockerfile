FROM apache/airflow:3.4.0

ARG AIRFLOW_VERSION=3.4.0
COPY requirements.txt /tmp/requirements.txt

# Java for PySpark. Copied from the official Temurin image: the Airflow base
# image is Debian 13, whose apt repositories no longer ship OpenJDK 17.
COPY --from=eclipse-temurin:17-jre /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="/opt/java/openjdk/bin:${PATH}"

USER airflow
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" \
    -r /tmp/requirements.txt \
    pyspark==4.2.0 \
    apache-airflow-providers-standard \
    apache-airflow-providers-databricks
