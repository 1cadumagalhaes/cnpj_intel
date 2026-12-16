# syntax=docker/dockerfile:1.7

FROM ghcr.io/astral-sh/uv:0.13.0@sha256:cdc6093146eb3ff6a40107b38f008b789e050e77ad87865e381d9917da55a168 AS uv-bin

FROM python:3.13-slim@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7 AS dbt-fusion-builder
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl bash ca-certificates \
    && curl -fsSL https://public.cdn.getdbt.com/fs/install/install.sh | bash -s -- --update --version 2.0.18 \
    && /root/.local/bin/dbt --version | grep -qx 'dbt 2.0.18' \
    && rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/*

FROM apache/airflow:slim-3.4.0-python3.13@sha256:371c258d67cd0a34bac60a28c940b65968b98dff2554e12b981f1df75b4be570

ARG OCI_REVISION=dev
ARG OCI_VERSION=0.1.0
ARG AIRFLOW_VERSION=3.4.0

LABEL org.opencontainers.image.title="cnpj-intel-airflow" \
      org.opencontainers.image.source="https://github.com/1cadumagalhaes/cnpj_intel" \
      org.opencontainers.image.revision="${OCI_REVISION}" \
      org.opencontainers.image.version="${OCI_VERSION}"

USER root
COPY --from=uv-bin /uv /usr/local/bin/uv
COPY --from=dbt-fusion-builder /root/.local/bin/dbt /usr/local/bin/dbt
RUN chmod 0755 /usr/local/bin/uv /usr/local/bin/dbt

USER 50000:0
WORKDIR /opt/airflow

COPY --chown=50000:0 pyproject.toml uv.lock README.md ./
COPY --chown=50000:0 src ./src
COPY --chown=50000:0 dbt ./dbt

RUN --mount=type=cache,target=/tmp/.cache/uv,uid=50000,gid=0,mode=0775 \
    UV_CACHE_DIR=/tmp/.cache/uv uv export --frozen --no-dev --no-emit-project --no-hashes -o /tmp/requirements.txt \
    && uv pip install --no-cache -r /tmp/requirements.txt "apache-airflow[statsd]==${AIRFLOW_VERSION}" \
    && uv pip install --no-cache --no-deps . \
    && rm -f /tmp/requirements.txt

RUN WAREHOUSE_PG_HOST=localhost \
    WAREHOUSE_PG_PORT=5432 \
    WAREHOUSE_PG_USER=warehouse \
    WAREHOUSE_PG_PASSWORD=placeholder \
    WAREHOUSE_PG_DB=warehouse \
    DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true \
    /usr/local/bin/dbt parse --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt

ENV AIRFLOW__CORE__EXECUTE_TASKS_NEW_PYTHON_INTERPRETER=True \
    DBT_PROJECT_DIR=/opt/airflow/dbt \
    DBT_EXECUTABLE_PATH=/usr/local/bin/dbt \
    DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true

USER 50000:0
