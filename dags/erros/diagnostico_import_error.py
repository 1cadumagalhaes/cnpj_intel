"""DAG didática de diagnóstico de erro de import no parsing (Aula 5).

O que esta DAG ensina:
- Erros de `import` no topo do arquivo acontecem durante o parsing do DAG pelo
  scheduler, antes de qualquer task rodar; o DAG não aparece na UI e o erro vai
  para `import_errors` do DagBag.
- Este arquivo é seguro por padrão: só simula o erro quando a variável de
  ambiente `CNPJ_SIMULAR_IMPORT_ERROR=1` está definida.
"""

from __future__ import annotations

import importlib
import os
from datetime import UTC, datetime

from airflow.sdk import dag, task

if os.getenv("CNPJ_SIMULAR_IMPORT_ERROR") == "1":
    importlib.import_module("modulo_inexistente_diagnostico_aula_05")


@dag(
    dag_id="diagnostico_import_error",
    description="Demonstra import error no parsing quando CNPJ_SIMULAR_IMPORT_ERROR=1.",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    tags=["diagnostico", "aula-05", "import-error"],
)
def diagnostico_import_error() -> None:
    @task
    def verificar_import() -> None:
        print(
            "[import-error] DAG parseada com sucesso: CNPJ_SIMULAR_IMPORT_ERROR != '1'",
            flush=True,
        )

    verificar_import()


diagnostico_import_error()
