"""Deterministic smoke tests for warehouse, Airflow, pipeline, and backfill (Aula 4)."""

from __future__ import annotations

import datetime as dt
import json
import subprocess
import time
from typing import Literal

import httpx

from cnpj_intel.lab.cluster import verify_kubeconfig
from cnpj_intel.lab.config import KUBE_CONTEXT, LabError, LabPaths, run_cmd

SmokeTarget = Literal["warehouse", "airflow", "pipeline", "backfill"]
SMOKE_TARGETS: tuple[str, ...] = ("warehouse", "airflow", "pipeline", "backfill")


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


def smoke_pipeline(paths: LabPaths) -> str:
    """Run cnpj_pipeline (demo 2026-11), reconcile marts, and run cnpj_isolated_audit."""
    for dag_id in ("cnpj_pipeline", "cnpj_isolated_audit"):
        _airflow_cli(paths, ["dags", "unpause", dag_id])

    stamp = int(time.time())
    pipeline_run_id = f"smoke-pipeline-{stamp}"
    _trigger_and_wait_dag(
        paths,
        "cnpj_pipeline",
        run_id=pipeline_run_id,
        conf={"mode": "demo", "month": "2026-11"},
        timeout_s=600,
    )

    states_raw = _airflow_cli(
        paths, ["tasks", "states-for-dag-run", "cnpj_pipeline", pipeline_run_id, "-o", "json"]
    )
    states = _parse_airflow_json(states_raw)
    task_map = {item.get("task_id"): item.get("state") for item in states}
    if not states or any(item.get("state") != "success" for item in states):
        raise LabError(f"Not all cnpj_pipeline tasks succeeded: {task_map}")
    for required_prefix in ("resolve_sources", "load_raw_archive", "dbt_warehouse"):
        if not any(str(tid).startswith(required_prefix) for tid in task_map):
            raise LabError(f"Expected task '{required_prefix}*' missing in {list(task_map)}")

    fct_count = int(
        _psql(
            paths,
            "warehouse",
            "warehouse",
            "SELECT COUNT(*) FROM marts.fct_mercado_cnpj WHERE compet_month = '2026-11'",
        )
    )
    uf_count = int(
        _psql(
            paths,
            "warehouse",
            "warehouse",
            "SELECT COUNT(*) FROM marts.dim_uf_resumo WHERE compet_month = '2026-11'",
        )
    )
    estab_sum = int(
        _psql(
            paths,
            "warehouse",
            "warehouse",
            "SELECT COALESCE(SUM(estabelecimentos), 0) FROM marts.dim_uf_resumo "
            "WHERE compet_month = '2026-11'",
        )
    )
    if fct_count <= 0 or uf_count <= 0 or estab_sum != 2000:
        raise LabError(
            "Warehouse mart reconciliation mismatch: "
            f"fct_mercado_cnpj={fct_count}, dim_uf_resumo={uf_count}, "
            f"sum={estab_sum} (expected 2000)"
        )

    audit_run_id = f"smoke-audit-{stamp}"
    _trigger_and_wait_dag(paths, "cnpj_isolated_audit", run_id=audit_run_id, timeout_s=180)
    return (
        f"pipeline: cnpj_pipeline={pipeline_run_id}, "
        f"fct={fct_count}, uf={uf_count}, estab_sum={estab_sum}, audit={audit_run_id}"
    )


def _parse_iso_date(raw: str, label: str) -> dt.date:
    try:
        parsed = dt.date.fromisoformat(raw)
    except ValueError as exc:
        raise LabError(f"Invalid {label} '{raw}': expected YYYY-MM-DD") from exc
    if parsed.isoformat() != raw:
        raise LabError(f"Invalid {label} '{raw}': expected YYYY-MM-DD")
    return parsed


def _expected_months(start_date: dt.date, end_date: dt.date) -> list[str]:
    cur = start_date.replace(day=1)
    if cur < start_date:
        cur = dt.date(cur.year + (cur.month // 12), (cur.month % 12) + 1, 1)
    months: list[str] = []
    while cur <= end_date:
        months.append(cur.strftime("%Y-%m"))
        cur = dt.date(cur.year + (cur.month // 12), (cur.month % 12) + 1, 1)
    return months


def run_native_backfill(
    paths: LabPaths,
    *,
    dag_id: str = "cnpj_pipeline",
    from_date: str = "2026-09-01",
    to_date: str = "2026-10-01",
    reprocess_behavior: Literal["none", "failed", "completed"] = "none",
    max_active_runs: int = 1,
    mode: Literal["demo", "receita"] = "demo",
    run_on_latest_version: bool | None = None,
    dry_run: bool = False,
    wait: bool = True,
    timeout_s: int = 600,
) -> str:
    """Create and optionally wait for an Airflow 3 native backfill across monthly partitions."""
    start_date = _parse_iso_date(from_date, "from_date")
    end_date = _parse_iso_date(to_date, "to_date")
    if start_date > end_date:
        raise LabError(f"Invalid backfill range: from_date ({from_date}) > to_date ({to_date})")
    if max_active_runs < 1:
        raise LabError(f"max_active_runs must be >= 1, got {max_active_runs}")

    if not dry_run:
        _airflow_cli(paths, ["dags", "unpause", dag_id])

    cmd = [
        "backfill",
        "create",
        "--dag-id",
        dag_id,
        "--from-date",
        f"{start_date.isoformat()}T00:00:00Z",
        # The monthly schedule ticks at America/Sao_Paulo midnight (03:00 UTC),
        # so the inclusive end date must cover the rest of that UTC day.
        "--to-date",
        f"{end_date.isoformat()}T23:59:59Z",
        "--reprocess-behavior",
        reprocess_behavior,
        "--max-active-runs",
        str(max_active_runs),
        "--dag-run-conf",
        json.dumps({"mode": mode}),
        *(["--run-on-latest-version"] if run_on_latest_version is True else []),
        *(["--no-run-on-latest-version"] if run_on_latest_version is False else []),
        *(["--dry-run"] if dry_run else []),
    ]
    output = _airflow_cli(paths, cmd, timeout=120)

    if dry_run:
        detail = output or "dry-run ok"
        return f"backfill ({dag_id} {from_date}..{to_date}, dry-run): {detail}"
    if not wait:
        detail = output or "submitted"
        return f"backfill ({dag_id} {from_date}..{to_date}, no-wait): {detail}"

    expected_months = _expected_months(start_date, end_date)
    if not expected_months:
        detail = output or "no start-of-month dates in range"
        return f"backfill ({dag_id} {from_date}..{to_date}, mode={mode}): {detail}"

    deadline = time.monotonic() + timeout_s
    month_states: dict[str, str] = {month: "pending" for month in expected_months}
    while True:
        raw = _airflow_cli(paths, ["dags", "list-runs", dag_id, "-o", "json"])
        runs = _parse_airflow_json(raw)
        by_month: dict[str, list[tuple[int, dict[str, object]]]] = {
            month: [] for month in expected_months
        }
        for idx, run in enumerate(runs):
            raw_date = str(run.get("logical_date") or run.get("execution_date") or "")
            month_key = raw_date[:7]
            if month_key in by_month:
                by_month[month_key].append((idx, run))

        all_succeeded = True
        for month in expected_months:
            indexed_runs = by_month[month]
            if not indexed_runs:
                month_states[month] = "pending"
                all_succeeded = False
                continue

            states = [str(run.get("state") or "unknown") for _, run in indexed_runs]
            if any(state in {"queued", "running"} for state in states):
                month_states[month] = next(s for s in states if s in {"queued", "running"})
                all_succeeded = False
                continue

            _, latest = max(
                indexed_runs,
                key=lambda item: (
                    str(item[1].get("start_date") or ""),
                    str(item[1].get("end_date") or ""),
                    str(item[1].get("run_id") or item[1].get("dag_run_id") or ""),
                    item[0],
                ),
            )
            latest_state = str(latest.get("state") or "unknown")
            month_states[month] = latest_state
            if latest_state == "failed":
                run_id = latest.get("run_id") or latest.get("dag_run_id") or "unknown"
                raise LabError(f"Backfill DAG {dag_id} run {run_id} for {month} failed")
            if latest_state != "success":
                all_succeeded = False

        if all_succeeded:
            return (
                f"backfill ({dag_id} {from_date}..{to_date}, mode={mode}): "
                f"months={','.join(expected_months)} succeeded"
            )
        if time.monotonic() >= deadline:
            break
        time.sleep(3)

    raise LabError(
        f"Timed out waiting for backfill of {dag_id} ({from_date}..{to_date}): {month_states}"
    )


def smoke_backfill(paths: LabPaths) -> str:
    """Run Airflow 3 native backfill for 2026-09..2026-10 and reconcile 3 months in Postgres."""
    backfill_summary = run_native_backfill(
        paths,
        dag_id="cnpj_pipeline",
        from_date="2026-09-01",
        to_date="2026-10-01",
        reprocess_behavior="failed",
        max_active_runs=1,
        mode="demo",
        dry_run=False,
        wait=True,
        timeout_s=600,
    )
    raw_rows = _psql(
        paths,
        "warehouse",
        "warehouse",
        "SELECT compet_month || '=' || COALESCE(SUM(estabelecimentos), 0) "
        "FROM marts.dim_uf_resumo "
        "WHERE compet_month IN ('2026-09', '2026-10', '2026-11') "
        "GROUP BY compet_month ORDER BY compet_month",
    )
    rows = [line.strip() for line in raw_rows.splitlines() if line.strip()]
    expected = ["2026-09=2000", "2026-10=2000", "2026-11=2000"]
    if rows != expected:
        raise LabError(f"Backfill mart reconciliation mismatch: expected {expected}, got {rows}")
    return (
        f"backfill: {backfill_summary}; "
        f"marts reconciled ({', '.join(rows)}; total=6000 establishments)"
    )


def run_smoke(paths: LabPaths, target: SmokeTarget = "pipeline") -> list[str]:
    """Run smoke checks for Aula 4 targets and return summary lines."""
    verify_kubeconfig(paths.kubeconfig)
    runners = {
        "warehouse": smoke_warehouse,
        "airflow": smoke_airflow,
        "pipeline": smoke_pipeline,
        "backfill": smoke_backfill,
    }
    if target not in runners:
        raise LabError(
            f"Unsupported smoke target {target!r}; valid targets: {', '.join(SMOKE_TARGETS)}"
        )
    return [runners[target](paths)]
