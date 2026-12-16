"""Verify a GitDagBundle task can import the installed cnpj_intel package."""

from __future__ import annotations

import importlib
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, task


@dag(
    dag_id="git_bundle_smoke",
    description="Check committed GitDagBundle visibility and installed cnpj_intel package.",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    dagrun_timeout=timedelta(minutes=5),
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=2)},
    tags=["smoke", "git-bundle"],
)
def git_bundle_smoke() -> None:
    @task
    def verify_source() -> dict[str, str]:
        dag_file = Path(__file__).resolve()
        module = importlib.import_module("cnpj_intel")
        module_file = getattr(module, "__file__", None)
        if not module_file:
            raise RuntimeError("cnpj_intel package has no __file__ attribute")
        result = {
            "dag_file": str(dag_file),
            "module_file": str(Path(module_file).resolve()),
            "python_version": sys.version,
        }
        print(result)
        return result

    verify_source()


git_bundle_smoke()
