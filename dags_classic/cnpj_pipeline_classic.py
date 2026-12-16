"""Classic-format mirror of ``cnpj_pipeline``: ``with DAG(...)`` + ``PythonOperator``.

Same ingestion plus dbt Fusion/Cosmos flow as ``cnpj_pipeline.py``, written without
``@dag``/``@task`` so the aula can compare both authoring styles side by side.
"""

from __future__ import annotations

import os
import shutil
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG, Param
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


def _resolve_sources(**context: Any) -> dict[str, Any]:
    from cnpj_intel.sources import ArchiveMode, discover_archives, validate_month

    month = validate_month(str(context["params"]["month"]).strip())
    mode_raw = str(context["params"]["mode"])
    if mode_raw not in ("demo", "receita"):
        raise ValueError(f"Unsupported archive mode: {mode_raw!r}")
    mode: ArchiveMode = mode_raw  # type: ignore[assignment]
    data_root = Path(os.getenv("CNPJ_DATA_ROOT", "/tmp/cnpj-data")) / mode  # noqa: S108
    archives = discover_archives(data_root, month, mode=mode)
    return {
        "month": month,
        "mode": mode,
        "archives": archives,
    }


def _load_raw_archive(**context: Any) -> dict[str, Any]:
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
    data_root = Path(os.getenv("CNPJ_DATA_ROOT", "/tmp/cnpj-data")) / mode  # noqa: S108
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
    tags=["cnpj", "dbt-fusion", "cosmos", "kubernetes", "classic", "comparacao"],
) as dag:
    resolve_sources = PythonOperator(
        task_id="resolve_sources",
        python_callable=_resolve_sources,
        executor_config=LIGHT,
    )

    load_raw_archive = PythonOperator(
        task_id="load_raw_archive",
        python_callable=_load_raw_archive,
        executor_config=MEDIUM,
    )

    has_manifest = DBT_MANIFEST_PATH.exists()
    execution_config = ExecutionConfig(
        execution_mode=ExecutionMode.LOCAL,
        invocation_mode=InvocationMode.SUBPROCESS,
        dbt_executable_path=DBT_EXECUTABLE,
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
                profile_args={"schema": "marts", "threads": 4},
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

    resolve_sources >> load_raw_archive >> dbt_warehouse
