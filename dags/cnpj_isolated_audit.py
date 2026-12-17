"""Isolated @task.kubernetes audit DAG proving workload image separation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task
from kubernetes.client import models as k8s


@dag(
    dag_id="cnpj_isolated_audit",
    description="Run deterministic audits inside isolated Python and Node containers.",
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

    # `kubernetes_cmd` executes the returned command inside the image, so the
    # target container does not need Python or the Airflow Task SDK installed.
    @task.kubernetes_cmd(
        image="node:22-slim@sha256:bb1bfa8eeb0ecbb463fc52f1b689d147b73f53cc57ab6cf0d22eb27504e27070",
        namespace="airflow",
        name="cnpj-isolated-node-audit",
        in_cluster=True,
        get_logs=True,
        is_delete_operator_pod=True,
        do_xcom_push=False,
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "50m", "memory": "64Mi"},
            limits={"memory": "192Mi"},
        ),
    )
    def isolated_node_audit() -> list[str]:
        script = """
const crypto = require("node:crypto");
const os = require("node:os");
const digest = crypto.createHash("sha256").update("cnpj-isolated-audit").digest("hex");
console.log(JSON.stringify({
  node_version: process.version,
  platform: `${os.platform()} ${os.release()} ${os.arch()}`,
  audit_sha256: digest,
}));
"""
        return ["node", "-e", script]

    isolated_stdlib_audit()
    isolated_node_audit()


cnpj_isolated_audit()
