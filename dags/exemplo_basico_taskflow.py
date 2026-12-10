"""Basic didactic DAG written with TaskFlow (``@dag`` + ``@task``).

Same four tasks as ``exemplo_basico_classic.py``, but XCom passing is implicit: the
return values of the ``@task`` functions are the arguments of the next task.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime
from typing import Any, cast

from airflow.sdk import dag, task


@dag(
    dag_id="exemplo_basico_taskflow",
    description="Exemplo didático de DAG simples com TaskFlow (@dag/@task).",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    tags=["exemplo", "taskflow", "comparacao"],
)
def exemplo_basico_taskflow() -> None:
    @task
    def inicio() -> None:
        print("Iniciando exemplo TaskFlow...")
        time.sleep(2)

    @task
    def gerar_lote() -> dict[str, int | str]:
        print("Gerando lote de arquivos CNPJ (estilo TaskFlow)...")
        return {"competencia": "2026-11", "arquivos": 3, "estilo": "taskflow"}

    @task
    def processar_lote(lote: dict[str, int | str]) -> dict[str, int | str]:
        print(f"Processando lote {lote['competencia']} com {lote['arquivos']} arquivos...")
        time.sleep(2)
        return {
            "competencia": lote["competencia"],
            "arquivos_processados": lote["arquivos"],
            "estilo": "taskflow",
        }

    @task
    def resumo(resultado: dict[str, int | str]) -> None:
        print(f"Resumo do processamento: {resultado}")

    started = inicio()
    lote = gerar_lote()
    resultado = processar_lote(cast(Any, lote))
    resumo(cast(Any, resultado))
    cast(Any, started) >> cast(Any, lote)


exemplo_basico_taskflow()
