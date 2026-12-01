# Airflow 3 image with the pipeline requirements installed.
# Built by infra/docker-compose.airflow.yml (build context = repo root).
# Code is not copied in: compose mounts common/, pipelines/ and the DAGs read only.
ARG AIRFLOW_VERSION=3.3.1
ARG PYTHON_VERSION=3.11
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ARG AIRFLOW_VERSION
COPY common/requirements.txt /tmp/req/common/requirements.txt
COPY pipelines/requirements.txt /tmp/req/pipelines/requirements.txt
# Pinning apache-airflow keeps pip from upgrading or downgrading Airflow itself.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/req/pipelines/requirements.txt
