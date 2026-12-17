"""Classic-format mirror of ``cnpj_pipeline``: ``with DAG(...)`` + ``PythonOperator``.

Same ingestion plus dbt Fusion/Cosmos flow as ``cnpj_pipeline.py``, written without
``@dag``/``@task`` so the aula can compare both authoring styles side by side.
"""

from __future__ import annotations

import logging
import os
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Asset, Param
from airflow.sdk.definitions.param import ParamsDict
from cosmos import (
    DbtTaskGroup,
    ExecutionConfig,
    ExecutionMode,
    InvocationMode,
    LoadMode,
    ProfileConfig,
    ProjectConfig,
    RenderConfig,
    TestBehavior,
)
from cosmos.profiles import PostgresUserPasswordProfileMapping

from cnpj_intel.k8s import LIGHT, MEDIUM, dbt_executor_config

logger = logging.getLogger(__name__)

CNPJ_MART_ASSET = Asset(
    "postgres://postgres.data.svc.cluster.local:5432/warehouse/marts/fct_mercado_cnpj"
)


def _resolve_dbt_dir() -> Path:
    env_dir = os.getenv("DBT_PROJECT_DIR")
    if env_dir and Path(env_dir).is_dir():
        return Path(env_dir)
    return Path(__file__).resolve().parent.parent / "dbt"


def _resolve_dbt_executable() -> str:
    if env_bin := os.getenv("DBT_EXECUTABLE_PATH"):
        return env_bin
    if found := shutil.which("dbt"):
        return found
    local_bin = Path.home() / ".local" / "bin" / "dbt"
    if local_bin.exists():
        return str(local_bin)
    return "dbt"


DBT_PROJECT_DIR = _resolve_dbt_dir()
DBT_MANIFEST_PATH = DBT_PROJECT_DIR / "target" / "manifest.json"
DBT_EXECUTABLE = _resolve_dbt_executable()
# dbt 2.0 GA still ships the postgres adapter behind this flag; without it
# `dbt parse` / `dbt ls` fail with InvalidConfig (dbt1005).
os.environ.setdefault("DBT_ALLOW_EXPERIMENTAL_ADAPTERS", "true")


def log_dag_failure(context: Any) -> None:
    """Log safe failure metadata (identifiers and exception class only, never PII or secrets)."""
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    exc = context.get("exception")
    logger.error(
        "DAG failure dag_id=%s run_id=%s task_id=%s exception_type=%s",
        getattr(dag_run, "dag_id", context.get("dag", "")),
        getattr(dag_run, "run_id", ""),
        getattr(ti, "task_id", ""),
        type(exc).__name__ if exc is not None else "Unknown",
    )


def _resolve_month(context: Any) -> str:
    from cnpj_intel.sources import validate_month

    raw_month = str(context["params"].get("month") or "").strip()
    if raw_month:
        return validate_month(raw_month)
    interval_start = context.get("data_interval_start") or context["logical_date"]
    return validate_month(interval_start.strftime("%Y-%m"))


def _resolve_sources(**context: Any) -> list[dict[str, str]]:
    from cnpj_intel.sources import ArchiveMode, discover_archives

    month = _resolve_month(context)
    mode_raw = str(context["params"]["mode"])
    if mode_raw not in ("demo", "receita"):
        raise ValueError(f"Unsupported archive mode: {mode_raw!r}")
    mode: ArchiveMode = mode_raw  # type: ignore[assignment]
    data_root = Path(os.getenv("CNPJ_DATA_ROOT", "/tmp/cnpj-data")) / mode  # noqa: S108
    names = discover_archives(data_root, month, mode=mode)
    return [{"name": name, "month": month, "mode": mode} for name in names]


def _load_raw_archive(name: str, month: str, mode: str) -> dict[str, int | float | str]:
    from cnpj_intel.db import build_warehouse_dsn
    from cnpj_intel.ingest import load_archive
    from cnpj_intel.sources import ArchiveMode

    if mode not in ("demo", "receita"):
        raise ValueError(f"Unsupported archive mode: {mode!r}")
    archive_mode: ArchiveMode = mode  # type: ignore[assignment]
    data_root = Path(os.getenv("CNPJ_DATA_ROOT", "/tmp/cnpj-data")) / archive_mode  # noqa: S108
    return load_archive(
        build_warehouse_dsn(),
        data_root,
        month,
        name,
        mode=archive_mode,
    )


def _publish_mart_asset(**context: Any) -> dict[str, int | str]:
    from cnpj_intel.db import build_warehouse_dsn, open_connection

    month = _resolve_month(context)
    dsn = build_warehouse_dsn()
    with open_connection(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                COUNT(*)::bigint,
                COALESCE(SUM(estabelecimentos), 0)::bigint,
                COALESCE(SUM(conflitos_empresa), 0)::bigint
            FROM marts.fct_mercado_cnpj
            WHERE compet_month = %s
            """,
            (month,),
        )
        mart_row = cur.fetchone()
        mart_rows = int(mart_row[0]) if mart_row is not None else 0
        estabelecimentos = int(mart_row[1]) if mart_row is not None else 0
        conflitos = int(mart_row[2]) if mart_row is not None else 0
        if mart_rows == 0 or estabelecimentos == 0:
            raise ValueError(f"marts.fct_mercado_cnpj is empty for month={month}")

        cur.execute(
            """
            SELECT COUNT(DISTINCT cnpj_basico)::bigint
            FROM intermediate.int_estabelecimentos_enriquecidos
            WHERE compet_month = %s
            """,
            (month,),
        )
        distinct_row = cur.fetchone()
        empresas_distintas = int(distinct_row[0]) if distinct_row is not None else 0

    return {
        "month": month,
        "mart_rows": mart_rows,
        "estabelecimentos": estabelecimentos,
        "empresas_distintas": empresas_distintas,
        "conflitos": conflitos,
    }


with DAG(
    dag_id="cnpj_pipeline_classic",
    description=(
        "Ingest Receita CNPJ archives into PostgreSQL and build dbt Fusion marts via Cosmos "
        "(classic operator style, no TaskFlow)."
    ),
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    max_active_tasks=6,
    dagrun_timeout=timedelta(hours=4),
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=20),
        "retry_exponential_backoff": True,
        "execution_timeout": timedelta(minutes=30),
    },
    on_failure_callback=log_dag_failure,
    params=cast(
        ParamsDict,
        {
            # Nullable so the Airflow UI backfill form does not flag the empty
            # default as a required missing value; blank falls back to the interval.
            "month": Param(None, type=["string", "null"]),
            "mode": Param("demo", enum=["demo", "receita"]),
        },
    ),
    tags=["cnpj", "dbt-fusion", "cosmos", "kubernetes", "classic", "comparacao"],
) as dag:
    resolve_sources = PythonOperator(
        task_id="resolve_sources",
        python_callable=_resolve_sources,
        executor_config=LIGHT,
    )

    load_raw_archive = PythonOperator.partial(
        task_id="load_raw_archive",
        python_callable=_load_raw_archive,
        executor_config=MEDIUM,
        max_active_tis_per_dag=int(os.getenv("CNPJ_MAX_ACTIVE_INGEST", "2")),
        execution_timeout=timedelta(minutes=60),
    ).expand(op_kwargs=resolve_sources.output)

    has_manifest = DBT_MANIFEST_PATH.exists()
    execution_config = ExecutionConfig(
        execution_mode=ExecutionMode.WATCHER,
        invocation_mode=InvocationMode.SUBPROCESS,
        dbt_executable_path=DBT_EXECUTABLE,
        setup_operator_args={
            "executor_config": MEDIUM,
            "execution_timeout": timedelta(hours=2),
        },
    )
    dbt_warehouse = DbtTaskGroup(
        group_id="dbt_warehouse",
        project_config=ProjectConfig(
            dbt_project_path=DBT_PROJECT_DIR,
            manifest_path=DBT_MANIFEST_PATH if has_manifest else None,
            project_name="cnpj_warehouse",
            install_dbt_deps=False,
        ),
        profile_config=ProfileConfig(
            profile_name="cnpj_warehouse",
            target_name="local",
            profile_mapping=PostgresUserPasswordProfileMapping(
                conn_id="warehouse_postgres",
                profile_args={"schema": "marts", "threads": int(os.getenv("DBT_THREADS", "2"))},
            ),
        ),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_MANIFEST if has_manifest else LoadMode.DBT_LS,
            invocation_mode=InvocationMode.SUBPROCESS,
            dbt_executable_path=DBT_EXECUTABLE,
            test_behavior=TestBehavior.AFTER_ALL,
            emit_datasets=False,
        ),
        execution_config=execution_config,
        operator_args={
            "executor_config": dbt_executor_config(execution_config),
        },
    )

    publish_mart_asset = PythonOperator(
        task_id="publish_mart_asset",
        python_callable=_publish_mart_asset,
        executor_config=LIGHT,
        outlets=[CNPJ_MART_ASSET],
    )

    resolve_sources >> load_raw_archive >> dbt_warehouse >> publish_mart_asset
