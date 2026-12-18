"""DAG didática de diagnóstico de timeout de task (Aula 5).

O que esta DAG ensina:
- `execution_timeout` é um limite de parede para a task: quando estourado, o
  Airflow marca a task como `failed` com `AirflowTaskTimeout` (não é retry de
  código, é tempo).
- Com `retries=0`, a falha é imediata e aparece no log/UI como timeout.
- O parâmetro `duracao_segundos` permite simular uma consulta dentro do limite
  (ex.: 5s) para comparar com a execução padrão de 45s que estoura os 15s.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.sdk import Param, dag, get_current_context, task

from cnpj_intel.k8s import LIGHT

logger = logging.getLogger(__name__)


def _log_failure(context: Any) -> None:
    """Registra apenas identificadores e o tipo da exceção, nunca PII ou segredos."""
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    exc = context.get("exception")
    logger.error(
        "Falha diagnostico dag_id=%s run_id=%s task_id=%s exception_type=%s",
        getattr(dag_run, "dag_id", context.get("dag", "")),
        getattr(dag_run, "run_id", ""),
        getattr(ti, "task_id", ""),
        type(exc).__name__ if exc is not None else "Unknown",
    )


@dag(
    dag_id="diagnostico_timeout",
    description="Simula consulta lenta para observar AirflowTaskTimeout ao estourar 15s.",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    params={"duracao_segundos": Param(45, type="integer")},
    on_failure_callback=_log_failure,
    tags=["diagnostico", "aula-05", "timeout", "sla"],
)
def diagnostico_timeout() -> None:
    @task(
        executor_config=LIGHT,
        execution_timeout=timedelta(seconds=15),
        retries=0,
    )
    def executar_consulta_lenta() -> None:
        import time

        duracao = int(get_current_context()["params"]["duracao_segundos"])
        decorrido = 0
        print(
            f"[timeout] iniciando consulta simulada de {duracao}s (limite de 15s)",
            flush=True,
        )
        while decorrido < duracao:
            passo = min(5, duracao - decorrido)
            time.sleep(passo)
            decorrido += passo
            print(f"[timeout] consulta em andamento: {decorrido}s", flush=True)
        print(f"[timeout] consulta concluída em {decorrido}s", flush=True)

    executar_consulta_lenta()


diagnostico_timeout()
