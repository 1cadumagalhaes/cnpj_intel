"""Deterministic smoke checks for the Aula 2 PostgreSQL + WhoDB warehouse."""

from __future__ import annotations

import subprocess
from typing import Literal

import httpx

from cnpj_intel.lab.cluster import verify_kubeconfig
from cnpj_intel.lab.config import KUBE_CONTEXT, LabError, LabPaths, run_cmd

SmokeTarget = Literal["warehouse"]
SMOKE_TARGETS: tuple[str, ...] = ("warehouse",)


def _kubectl(
    paths: LabPaths,
    args: list[str],
    *,
    input_text: str | None = None,
    check: bool = True,
    timeout: float | None = 120,
) -> subprocess.CompletedProcess[str]:
    return run_cmd(
        ["kubectl", "--kubeconfig", str(paths.kubeconfig), "--context", KUBE_CONTEXT, *args],
        input_text=input_text,
        check=check,
        timeout=timeout,
    )


def _psql(
    paths: LabPaths,
    user: str,
    dbname: str,
    sql_query: str,
    *,
    tuples_only: bool = True,
    variables: dict[str, str] | None = None,
) -> str:
    flags = ["-X", "-v", "ON_ERROR_STOP=1"]
    if variables:
        for key, val in variables.items():
            flags.extend(["-v", f"{key}={val}"])
    if tuples_only:
        flags.append("-qAt")
    if variables:
        proc = _kubectl(
            paths,
            [
                "exec",
                "-i",
                "-n",
                "data",
                "deploy/postgres",
                "--",
                "psql",
                "-U",
                user,
                "-d",
                dbname,
                *flags,
                "-f",
                "-",
            ],
            input_text=f"{sql_query.rstrip(';')};\n",
        )
    else:
        proc = _kubectl(
            paths,
            [
                "exec",
                "-n",
                "data",
                "deploy/postgres",
                "--",
                "psql",
                "-U",
                user,
                "-d",
                dbname,
                *flags,
                "-c",
                sql_query,
            ],
        )
    return (proc.stdout or "").strip()


def smoke_warehouse(paths: LabPaths) -> str:
    """Verify Postgres roles/databases (airflow, warehouse, keda_queue) and WhoDB HTTP 200."""
    roles = _psql(
        paths,
        "postgres",
        "postgres",
        "SELECT rolname FROM pg_roles WHERE rolname IN ('airflow', 'warehouse', 'keda') ORDER BY 1",
    ).splitlines()
    if sorted(roles) != ["airflow", "keda", "warehouse"]:
        raise LabError(f"Expected Postgres roles [airflow, keda, warehouse], got {roles}")

    dbs = _psql(
        paths,
        "postgres",
        "postgres",
        "SELECT datname FROM pg_database "
        "WHERE datname IN ('airflow', 'warehouse', 'keda_queue') ORDER BY 1",
    ).splitlines()
    if sorted(dbs) != ["airflow", "keda_queue", "warehouse"]:
        raise LabError(f"Expected Postgres databases [airflow, keda_queue, warehouse], got {dbs}")

    try:
        resp = httpx.get("http://127.0.0.1:18081/", timeout=10.0, follow_redirects=True)
    except httpx.HTTPError as exc:
        raise LabError(f"WhoDB HTTP check failed: {exc}") from exc
    if resp.status_code != 200:
        raise LabError(f"WhoDB returned HTTP {resp.status_code} (expected 200)")
    return "warehouse: Postgres roles/databases OK; WhoDB HTTP 200"


def run_smoke(paths: LabPaths, target: SmokeTarget = "warehouse") -> list[str]:
    """Run smoke checks for Aula 2 targets and return summary lines."""
    verify_kubeconfig(paths.kubeconfig)
    if target != "warehouse":
        raise LabError(f"Unsupported smoke target {target!r}; valid targets: warehouse")
    return [smoke_warehouse(paths)]
