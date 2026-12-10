"""DAG inicial sequencial do CNPJ Intel usando TaskFlow API (Airflow 3).

Na Aula 1, o pipeline orquestra descoberta de fontes, ingestão streaming no
PostgreSQL e transformação Medalhão inicial em SQL sequencial. Nas Aulas 3 e 4,
as camadas silver/gold/mart evoluem para modelos dbt Fusion com Cosmos e
execução distribuída no Kubernetes.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

from airflow.sdk import Param, dag, get_current_context, task


@dag(
    dag_id="cnpj_pipeline",
    description="Pipeline sequencial inicial Receita CNPJ -> PostgreSQL (TaskFlow API).",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
    },
    params={
        "month": Param("2026-11", type="string"),
        "mode": Param("demo", enum=["demo", "receita"]),
    },
    tags=["cnpj", "taskflow", "aula-01"],
)
def cnpj_pipeline() -> None:
    @task
    def resolve_sources() -> dict[str, Any]:
        import os

        from cnpj_intel.sources import ArchiveMode, discover_archives, validate_month

        context = get_current_context()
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

    @task
    def load_raw_archives(source_plan: dict[str, Any]) -> dict[str, Any]:
        from cnpj_intel.db import build_warehouse_dsn
        from cnpj_intel.ingest import load_archive
        from cnpj_intel.sources import ArchiveMode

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

    @task
    def build_silver(ingest_summary: dict[str, Any]) -> dict[str, Any]:
        """Valida a camada raw e prepara a camada silver (evolui para dbt Fusion na Aula 3)."""
        from cnpj_intel.db import build_warehouse_dsn, fetch_ingestion_status, open_connection

        month = str(ingest_summary["month"])
        with open_connection(build_warehouse_dsn()) as conn:
            runs = fetch_ingestion_status(conn, month=month)
        return {
            "month": month,
            "layer": "silver",
            "ingestion_runs": len(runs),
            "total_rows": sum(int(run["rows"]) for run in runs),
        }

    @task
    def build_gold(silver_summary: dict[str, Any]) -> dict[str, Any]:
        """Consolida métricas intermediárias (evolui para dbt intermediate na Aula 3)."""
        from cnpj_intel.db import build_warehouse_dsn, open_connection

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

    @task
    def build_mart(gold_summary: dict[str, Any]) -> dict[str, Any]:
        """Finaliza a camada mart do CNPJ Intel (evolui para dbt marts + Asset nas Aulas 3-5)."""
        from cnpj_intel.db import build_warehouse_dsn, open_connection

        month = str(gold_summary["month"])
        with open_connection(build_warehouse_dsn()) as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(DISTINCT cnpj_basico)::bigint "
                "FROM raw.empresas WHERE compet_month = %s",
                (month,),
            )
            row = cur.fetchone()
        return {
            "month": month,
            "layer": "mart",
            "estabelecimentos": int(gold_summary["estabelecimentos"]),
            "empresas_distintas": int(row[0]) if row is not None else 0,
        }

    sources = resolve_sources()
    loaded = load_raw_archives(cast(dict[str, Any], sources))
    silver = build_silver(cast(dict[str, Any], loaded))
    gold = build_gold(cast(dict[str, Any], silver))
    build_mart(cast(dict[str, Any], gold))


cnpj_pipeline()
