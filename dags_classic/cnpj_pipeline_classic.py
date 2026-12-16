"""Classic-format mirror of ``cnpj_pipeline`` for Aula 1: ``with DAG(...)`` + ``PythonOperator``.

Same sequential flow as ``cnpj_pipeline.py`` (descoberta de fontes, ingestão streaming no
PostgreSQL e transformação Medalhão inicial em SQL sequencial), written without
``@dag``/``@task`` so the aula can compare both authoring styles side by side.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Param
from airflow.sdk.definitions.param import ParamsDict


def _resolve_sources(**context: Any) -> dict[str, Any]:
    from cnpj_intel.sources import ArchiveMode, discover_archives, validate_month

    month = validate_month(str(context["params"]["month"]).strip())
    mode_raw = str(context["params"]["mode"])
    if mode_raw not in ("demo", "receita"):
        raise ValueError(f"Unsupported archive mode: {mode_raw!r}")
    mode: ArchiveMode = mode_raw  # type: ignore[assignment]
    data_root = Path(os.getenv("CNPJ_DATA_ROOT", ".local/cnpj-data")) / mode
    archives = discover_archives(data_root, month, mode=mode)
    return {
        "month": month,
        "mode": mode,
        "data_root": str(data_root),
        "archives": archives,
    }


def _load_raw_archives(**context: Any) -> dict[str, Any]:
    from cnpj_intel.db import build_warehouse_dsn
    from cnpj_intel.ingest import load_archive
    from cnpj_intel.sources import ArchiveMode

    source_plan = context["ti"].xcom_pull(task_ids="resolve_sources")
    if not isinstance(source_plan, dict):
        raise ValueError(f"Plano de fontes inesperado recebido via XCom: {source_plan!r}")
    month = str(source_plan["month"])
    mode_raw = str(source_plan["mode"])
    if mode_raw not in ("demo", "receita"):
        raise ValueError(f"Unsupported archive mode: {mode_raw!r}")
    mode: ArchiveMode = mode_raw  # type: ignore[assignment]
    data_root = Path(str(source_plan["data_root"]))
    dsn = build_warehouse_dsn()

    results = [
        load_archive(dsn, data_root, month, name, mode=mode) for name in source_plan["archives"]
    ]
    return {
        "month": month,
        "mode": mode,
        "files_loaded": len(results),
        "total_rows": sum(int(item["rows"]) for item in results),
    }


def _build_silver(**context: Any) -> dict[str, Any]:
    """Valida a camada raw e prepara a camada silver (evolui para dbt Fusion na Aula 3)."""
    from cnpj_intel.db import build_warehouse_dsn, fetch_ingestion_status, open_connection

    ingest_summary = context["ti"].xcom_pull(task_ids="load_raw_archives")
    if not isinstance(ingest_summary, dict):
        raise ValueError(f"Resumo de ingestão inesperado recebido via XCom: {ingest_summary!r}")
    month = str(ingest_summary["month"])
    with open_connection(build_warehouse_dsn()) as conn:
        runs = fetch_ingestion_status(conn, month=month)
    return {
        "month": month,
        "layer": "silver",
        "ingestion_runs": len(runs),
        "total_rows": sum(int(run["rows"]) for run in runs),
    }


def _build_gold(**context: Any) -> dict[str, Any]:
    """Consolida métricas intermediárias (evolui para dbt intermediate na Aula 3)."""
    from cnpj_intel.db import build_warehouse_dsn, open_connection

    silver_summary = context["ti"].xcom_pull(task_ids="build_silver")
    if not isinstance(silver_summary, dict):
        raise ValueError(f"Resumo silver inesperado recebido via XCom: {silver_summary!r}")
    month = str(silver_summary["month"])
    with open_connection(build_warehouse_dsn()) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*)::bigint FROM raw.estabelecimentos WHERE compet_month = %s",
            (month,),
        )
        row = cur.fetchone()
    return {
        "month": month,
        "layer": "gold",
        "estabelecimentos": int(row[0]) if row is not None else 0,
    }


def _build_mart(**context: Any) -> dict[str, Any]:
    """Finaliza a camada mart do CNPJ Intel (evolui para dbt marts + Asset nas Aulas 3-5)."""
    from cnpj_intel.db import build_warehouse_dsn, open_connection

    gold_summary = context["ti"].xcom_pull(task_ids="build_gold")
    if not isinstance(gold_summary, dict):
        raise ValueError(f"Resumo gold inesperado recebido via XCom: {gold_summary!r}")
    month = str(gold_summary["month"])
    with open_connection(build_warehouse_dsn()) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(DISTINCT cnpj_basico)::bigint FROM raw.empresas WHERE compet_month = %s",
            (month,),
        )
        row = cur.fetchone()
    return {
        "month": month,
        "layer": "mart",
        "estabelecimentos": int(gold_summary["estabelecimentos"]),
        "empresas_distintas": int(row[0]) if row is not None else 0,
    }


with DAG(
    dag_id="cnpj_pipeline_classic",
    description="Pipeline sequencial inicial Receita CNPJ -> PostgreSQL (estilo clássico).",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
    },
    params=cast(
        ParamsDict,
        {
            "month": Param("2026-11", type="string"),
            "mode": Param("demo", enum=["demo", "receita"]),
        },
    ),
    tags=["cnpj", "classic", "comparacao", "aula-01"],
) as dag:
    resolve_sources = PythonOperator(
        task_id="resolve_sources",
        python_callable=_resolve_sources,
    )

    load_raw_archives = PythonOperator(
        task_id="load_raw_archives",
        python_callable=_load_raw_archives,
    )

    build_silver = PythonOperator(
        task_id="build_silver",
        python_callable=_build_silver,
    )

    build_gold = PythonOperator(
        task_id="build_gold",
        python_callable=_build_gold,
    )

    build_mart = PythonOperator(
        task_id="build_mart",
        python_callable=_build_mart,
    )

    resolve_sources >> load_raw_archives >> build_silver >> build_gold >> build_mart
