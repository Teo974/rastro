# Airflow 3 + a Java runtime + the rastro CLI in its *own* virtualenv, so Airflow's
# pinned dependencies and Spark's never have to agree.
FROM apache/airflow:3.4.0-python3.12

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless \
 && apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow
COPY --chown=airflow:root pyproject.toml README.md LICENSE /opt/rastro/pkg/
COPY --chown=airflow:root src /opt/rastro/pkg/src
COPY --chown=airflow:root sql /opt/rastro/pkg/sql
RUN python -m venv /opt/rastro/venv \
 && /opt/rastro/venv/bin/pip install --no-cache-dir "/opt/rastro/pkg[spark,postgres]"

ENV RASTRO_BIN=/opt/rastro/venv/bin/rastro \
    RASTRO_DRIVER_MEMORY=1g
