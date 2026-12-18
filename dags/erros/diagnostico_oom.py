"""DAG didática de diagnóstico de OOM (Out Of Memory) no Kubernetes (Aula 5).

O que esta DAG ensina:
- Quando o container ultrapassa o `limits.memory` do pod, o kernel Linux aciona o
  OOM killer e encerra o processo com o sinal 9 (SIGKILL).
- No Airflow e no Kubernetes isso aparece como task em estado `upstream_failed`/
  `failed`, evento `OOMKilled` em `kubectl describe pod` e exit code 137
  (128 + 9).
- No Grafana, o alerta `KubernetesContainerOomKilled` dispara quando o
  `kube-state-metrics` reporta esse motivo de término.

A task aloca memória física em blocos de 8 MiB até estourar o limite de 64Mi
do pod, forçando o OOM killer a agir.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, task
from kubernetes.client import models as k8s


@dag(
    dag_id="diagnostico_oom",
    description="Aloca memória até estourar o limite do pod e provocar OOMKilled (Exit Code 137).",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    tags=["diagnostico", "aula-05", "oom", "kubernetes"],
)
def diagnostico_oom() -> None:
    @task.kubernetes(
        image="python:3.13-slim@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7",
        namespace="airflow",
        name="diagnostico-oom",
        in_cluster=True,
        get_logs=True,
        on_finish_action="keep_pod",
        do_xcom_push=False,
        retries=0,
        execution_timeout=timedelta(minutes=5),
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "50m", "memory": "32Mi"},
            limits={"memory": "64Mi"},
        ),
    )
    def alocar_ate_oom() -> None:
        import time

        blocks: list[bytearray] = []
        while True:
            buf = bytearray(8 * 1024 * 1024)
            for offset in range(0, len(buf), 4096):
                buf[offset] = 1
            blocks.append(buf)
            print(f"Alocados {len(blocks) * 8} MiB", flush=True)
            time.sleep(0.2)

    alocar_ate_oom()


diagnostico_oom()
