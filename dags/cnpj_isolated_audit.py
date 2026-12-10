"""Isolated @task.kubernetes audit DAG proving workload image separation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task
from kubernetes.client import models as k8s


@dag(
    dag_id="cnpj_isolated_audit",
    description="Run deterministic stdlib-only audit inside an isolated Python container.",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=15),
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=15),
        "execution_timeout": timedelta(minutes=5),
    },
    tags=["cnpj", "isolation", "kubernetes"],
)
def cnpj_isolated_audit() -> None:
    @task.kubernetes(
        image="python:3.13-slim@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7",
        namespace="airflow",
        name="cnpj-isolated-audit",
        in_cluster=True,
        get_logs=True,
        is_delete_operator_pod=True,
        do_xcom_push=False,
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "50m", "memory": "64Mi"},
            limits={"memory": "192Mi"},
        ),
    )
    def isolated_stdlib_audit() -> None:
        import hashlib
        import platform
        import sys

        digest = hashlib.sha256(b"cnpj-isolated-audit").hexdigest()
        print(
            {
                "python_version": sys.version.split()[0],
                "platform": platform.platform(),
                "audit_sha256": digest,
            }
        )

    isolated_stdlib_audit()


cnpj_isolated_audit()
