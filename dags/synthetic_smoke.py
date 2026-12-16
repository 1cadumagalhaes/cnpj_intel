"""Deterministic, side-effect-free DAG used only to validate Airflow execution."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from airflow.sdk import Param, dag, get_current_context, task


@dag(
    dag_id="synthetic_smoke",
    description="Local executor smoke test; no CNPJ or external data access.",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    dagrun_timeout=timedelta(minutes=5),
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=2)},
    params={"refs_mode": Param("synthetic", const="synthetic")},
    tags=["synthetic", "smoke"],
)
def synthetic_smoke() -> None:
    @task
    def deterministic_result() -> str:
        context = get_current_context()
        if context["params"]["refs_mode"] != "synthetic":
            raise ValueError("Only synthetic references are supported by the smoke DAG")
        return "cnpj-intel-smoke-ok"

    deterministic_result()


synthetic_smoke()
