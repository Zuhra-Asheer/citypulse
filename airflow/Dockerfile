FROM apache/airflow:2.9.3-python3.11

# ---------------------------------------------------------------------------
# System dependencies: PySpark (used by transform_weather DAG) needs a JVM.
# We detect the actual java install path so this Dockerfile works on both
# amd64 and arm64 hosts (the package path differs between them).
# ---------------------------------------------------------------------------
USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        curl \
        procps \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

RUN JAVA_BIN_REAL=$(readlink -f /usr/bin/java) \
    && JAVA_HOME_REAL=$(dirname "$(dirname "$JAVA_BIN_REAL")") \
    && ln -s "$JAVA_HOME_REAL" /usr/lib/jvm/default-java

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# ---------------------------------------------------------------------------
# PostgreSQL JDBC driver, used by the PySpark transform job to read
# staging.weather_raw and write the warehouse fact tables.
# ---------------------------------------------------------------------------
RUN mkdir -p /opt/spark_jars \
    && curl -fsSL -o /opt/spark_jars/postgresql-42.7.3.jar \
        https://jdbc.postgresql.org/download/postgresql-42.7.3.jar

# ---------------------------------------------------------------------------
# Python dependencies
# ---------------------------------------------------------------------------
USER airflow

# Installing extra packages into an official Airflow image WITHOUT pinning
# against Airflow's own constraints file lets pip's resolver silently
# upgrade/downgrade packages Airflow's CLI depends on (this is what breaks
# the `airflow` command itself, not just an import). Using the matching
# constraints file for this exact Airflow + Python version prevents that:
# pyspark/kafka-python/etc. still install their own latest versions, but
# anything Airflow itself pins stays untouched.
ARG AIRFLOW_VERSION=2.9.3
ARG PYTHON_VERSION=3.11
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
