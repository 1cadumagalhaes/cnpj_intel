"""Basic didactic DAG in the classic style: ``with DAG(...)`` + classic operators.

Four tasks with explicit XCom plumbing (``ti.xcom_pull``) and ``>>`` dependencies.
Compare with ``exemplo_basico_taskflow.py``, which expresses the same flow with
``@dag``/``@task``.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime
from typing import Any

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def _gerar_lote() -> dict[str, int | str]:
    print("Gerando lote de arquivos CNPJ (estilo clássico)...")
    return {"competencia": "2026-11", "arquivos": 3, "estilo": "classic"}


def _processar_lote(**context: Any) -> dict[str, int | str]:
    lote = context["ti"].xcom_pull(task_ids="gerar_lote")
    if not isinstance(lote, dict):
        raise ValueError(f"Lote inesperado recebido via XCom: {lote!r}")
    print(f"Processando lote {lote['competencia']} com {lote['arquivos']} arquivos...")
    time.sleep(2)
    return {
        "competencia": lote["competencia"],
        "arquivos_processados": lote["arquivos"],
        "estilo": "classic",
    }


def _exibir_resumo(**context: Any) -> None:
    resumo = context["ti"].xcom_pull(task_ids="processar_lote")
    print(f"Resumo do processamento: {resumo}")


with DAG(
    dag_id="exemplo_basico_classic",
    description="Exemplo didático de DAG simples no formato clássico, sem TaskFlow.",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    tags=["exemplo", "classic", "comparacao"],
) as dag:
    inicio = BashOperator(
        task_id="inicio",
        bash_command='echo "Iniciando exemplo clássico (sem TaskFlow)..." && sleep 2',
    )

    gerar_lote = PythonOperator(
        task_id="gerar_lote",
        python_callable=_gerar_lote,
    )

    processar_lote = PythonOperator(
        task_id="processar_lote",
        python_callable=_processar_lote,
    )

    resumo = PythonOperator(
        task_id="resumo",
        python_callable=_exibir_resumo,
    )

    inicio >> gerar_lote >> processar_lote >> resumo
