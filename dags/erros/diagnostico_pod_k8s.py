"""DAG didática de diagnóstico de falha de Pod no Kubernetes (Aula 5).

O que esta DAG ensina:
- Quando a imagem referenciada no pod não existe no registry, o kubelet não
  consegue baixá-la e o pod fica em `ImagePullBackOff`/`ErrImagePull`.
- `kubectl describe pod` mostra o evento de pull falhando, e o Airflow aguarda
  `startup_timeout_seconds` antes de marcar a task como falha.
- A imagem `:v999` é intencionalmente inexistente para reproduzir o cenário.
"""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.sdk import dag, task
from kubernetes.client import models as k8s


@dag(
    dag_id="diagnostico_pod_k8s",
    description="Tenta subir um pod com imagem inexistente para observar ImagePullBackOff.",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    tags=["diagnostico", "aula-05", "kubernetes", "imagepull"],
)
def diagnostico_pod_k8s() -> None:
    @task.kubernetes(
        image="k3d-cnpj-registry.localhost:5111/cnpj-intel-imagem-inexistente:v999",
        namespace="airflow",
        name="diagnostico-imagepull",
        in_cluster=True,
        get_logs=True,
        on_finish_action="keep_pod",
        do_xcom_push=False,
        startup_timeout_seconds=45,
        retries=0,
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "50m", "memory": "64Mi"},
            limits={"memory": "128Mi"},
        ),
    )
    def executar_imagem_inexistente() -> None:
        print("[imagepull] se você está lendo isto, a imagem existiu.", flush=True)

    executar_imagem_inexistente()


diagnostico_pod_k8s()
