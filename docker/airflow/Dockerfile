FROM apache/airflow:2.10.5-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYTHONUNBUFFERED=1

USER airflow
COPY --chown=airflow:root requirements-*.txt /tmp/marketpulse-requirements/
RUN python -m venv /home/airflow/marketpulse-venv \
    && /home/airflow/marketpulse-venv/bin/pip install --no-cache-dir \
        -r /tmp/marketpulse-requirements/requirements-analytics.txt
