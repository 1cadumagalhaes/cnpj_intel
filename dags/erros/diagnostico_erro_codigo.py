"""DAG didática de diagnóstico de erro de código de aplicação (Aula 5).

O que esta DAG ensina:
- Um erro de schema/dado na aplicação (ex.: coluna obrigatória vazia) sobe como
  exceção Python e marca a task como `failed`.
- `retries=1` executa a task novamente; se o problema é determinístico (dado
  inválido), a segunda tentativa falha do mesmo jeito.
- `on_failure_callback` registra metadados seguros (dag_id, run_id, task_id e
  tipo da exceção) no log do scheduler, sem expor dados sensíveis.
- O parâmetro `corrigir_dados=True` simula a correção do lote e faz a task
  concluir com sucesso em uma nova execução.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from typing import Any, cast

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
    dag_id="diagnostico_erro_codigo",
    description="Simula schema drift em lote CNPJ para observar retry e callback de falha.",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    params={"corrigir_dados": Param(False, type="boolean")},
    tags=["diagnostico", "aula-05", "aplicacao", "retry"],
)
def diagnostico_erro_codigo() -> None:
    @task(executor_config=LIGHT)
    def ler_lote_simulado() -> dict[str, int | str]:
        lote: dict[str, int | str] = {
            "arquivo": "Estabelecimentos0.zip",
            "linhas": 1000,
            "linha_invalida": 42,
        }
        print(f"[erro-codigo] lote lido: {lote}", flush=True)
        return lote

    @task(
        executor_config=LIGHT,
        retries=1,
        retry_delay=timedelta(seconds=10),
        on_failure_callback=_log_failure,
    )
    def validar_schema_cnpj(lote: dict[str, int | str]) -> int:
        corrigir = bool(get_current_context()["params"]["corrigir_dados"])
        if not corrigir:
            raise ValueError(
                "Schema drift em Estabelecimentos0.zip: coluna 'cnpj_basico' vazia na linha 42"
            )
        linhas = int(lote["linhas"])
        print(
            f"[erro-codigo] lote {lote['arquivo']} validado com sucesso ({linhas} linhas)",
            flush=True,
        )
        return linhas

    lote = ler_lote_simulado()
    validar_schema_cnpj(cast(dict[str, int | str], lote))


diagnostico_erro_codigo()
