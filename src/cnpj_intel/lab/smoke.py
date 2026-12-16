"""Deterministic smoke tests for warehouse and Airflow (Aula 3)."""

from __future__ import annotations

import json
import subprocess
import time
from typing import Literal

import httpx

from cnpj_intel.lab.cluster import verify_kubeconfig
from cnpj_intel.lab.config import KUBE_CONTEXT, LabError, LabPaths, run_cmd

SmokeTarget = Literal["warehouse", "airflow"]
SMOKE_TARGETS: tuple[str, ...] = ("warehouse", "airflow")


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


def _airflow_cli(paths: LabPaths, args: list[str], *, timeout: float = 60) -> str:
    proc = _kubectl(
        paths,
        [
            "exec",
            "-n",
            "airflow",
            "deployment/airflow-scheduler",
            "-c",
            "scheduler",
            "--",
            "airflow",
            *args,
        ],
        timeout=timeout,
    )
    return (proc.stdout or "").strip()


def _parse_airflow_json(raw: str) -> list[dict[str, object]]:
    """Parse JSON list from Airflow CLI stdout, skipping leading/trailing warning lines."""
    text = raw.strip()
    if not text:
        return []
    decoder = json.JSONDecoder()
    lines = text.splitlines()
    parsed: object = None
    found = False
    for idx, line in enumerate(lines):
        if line.lstrip().startswith("["):
            candidate = "\n".join(lines[idx:]).lstrip()
            try:
                parsed, _ = decoder.raw_decode(candidate)
                found = True
                break
            except json.JSONDecodeError:
                continue
    if not found:
        raise LabError(f"Expected JSON list from Airflow CLI, got: {text[:300]}")
    if not isinstance(parsed, list):
        raise LabError(f"Expected JSON list from Airflow CLI, got {type(parsed).__name__}")
    return parsed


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


def _trigger_and_wait_dag(
    paths: LabPaths,
    dag_id: str,
    *,
    run_id: str,
    conf: dict[str, object] | None = None,
    timeout_s: int = 240,
) -> dict[str, object]:
    _airflow_cli(paths, ["dags", "unpause", dag_id])
    cmd = ["dags", "trigger", dag_id, "--run-id", run_id, "-o", "json"]
    if conf is not None:
        cmd.extend(["--conf", json.dumps(conf)])
    _airflow_cli(paths, cmd)

    deadline = time.monotonic() + timeout_s
    last_state = "unknown"
    while time.monotonic() < deadline:
        raw = _airflow_cli(paths, ["dags", "list-runs", dag_id, "-o", "json"])
        runs = _parse_airflow_json(raw)
        match = next(
            (r for r in runs if (r.get("run_id") or r.get("dag_run_id")) == run_id),
            None,
        )
        if match is not None:
            last_state = str(match.get("state") or "unknown")
            if last_state == "success":
                return match
            if last_state == "failed":
                raise LabError(f"DAG {dag_id} run {run_id} failed")
        time.sleep(3)
    raise LabError(f"Timed out waiting for DAG {dag_id} run {run_id} (last state={last_state})")


def smoke_airflow(paths: LabPaths) -> str:
    """Verify Airflow API health, zero DAG import errors, and synthetic_smoke worker execution."""
    health_ok = False
    for endpoint in ("http://127.0.0.1:18080/api/v2/monitor/health", "http://127.0.0.1:18080/"):
        try:
            resp = httpx.get(endpoint, timeout=10.0, follow_redirects=True)
            if resp.status_code == 200:
                health_ok = True
                break
        except httpx.HTTPError:
            continue
    if not health_ok:
        raise LabError("Airflow API server did not return HTTP 200 on 127.0.0.1:18080")

    errors_raw = _airflow_cli(paths, ["dags", "list-import-errors", "-o", "json"])
    errors = _parse_airflow_json(errors_raw)
    if errors:
        raise LabError(f"Airflow DAG import errors found: {errors}")

    run_id = f"smoke-{int(time.time())}"
    _trigger_and_wait_dag(
        paths,
        "synthetic_smoke",
        run_id=run_id,
        conf={"refs_mode": "synthetic"},
        timeout_s=180,
    )
    return f"airflow: health OK, 0 import errors, synthetic_smoke run {run_id} succeeded"


def run_smoke(paths: LabPaths, target: SmokeTarget = "airflow") -> list[str]:
    """Run smoke checks for Aula 3 targets and return summary lines."""
    verify_kubeconfig(paths.kubeconfig)
    runners = {
        "warehouse": smoke_warehouse,
        "airflow": smoke_airflow,
    }
    if target not in runners:
        raise LabError(f"Unsupported smoke target {target!r}; valid targets: warehouse, airflow")
    return [runners[target](paths)]
