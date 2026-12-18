"""Deterministic smoke tests for warehouse, Airflow, pipeline, KEDA, observability, and Argo."""

from __future__ import annotations

import base64
import binascii
import datetime as dt
import json
import subprocess
import time
from typing import Literal

import httpx

from cnpj_intel.lab.cluster import verify_kubeconfig
from cnpj_intel.lab.config import (
    KUBE_CONTEXT,
    LabError,
    LabPaths,
    assert_no_symlinks,
    assert_safe_local_tree,
    run_cmd,
)

SmokeTarget = Literal[
    "all",
    "warehouse",
    "airflow",
    "pipeline",
    "backfill",
    "keda",
    "observability",
    "argo",
]
SMOKE_TARGETS: tuple[str, ...] = (
    "warehouse",
    "airflow",
    "pipeline",
    "backfill",
    "keda",
    "observability",
    "argo",
)
ARGO_APPLICATIONS: tuple[str, ...] = (
    "cnpj-platform",
    "cnpj-warehouse",
    "cnpj-airflow",
    "cnpj-monitoring",
    "cnpj-grafana",
    "cnpj-argo-demo",
)


def _kubectl(
    paths: LabPaths,
    args: list[str],
    *,
    input_text: str | None = None,
    check: bool = True,
    timeout: float | None = 120,
) -> subprocess.CompletedProcess[str]:
    proc = run_cmd(
        ["kubectl", "--kubeconfig", str(paths.kubeconfig), "--context", KUBE_CONTEXT, *args],
        input_text=input_text,
        check=check,
        timeout=timeout,
    )
    return proc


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


def _wait_for_auto_dag_run(
    paths: LabPaths,
    dag_id: str,
    *,
    previous_run_ids: set[str],
    timeout_s: int = 180,
) -> dict[str, object]:
    deadline = time.monotonic() + timeout_s
    last_state = "pending"
    while time.monotonic() < deadline:
        raw = _airflow_cli(paths, ["dags", "list-runs", dag_id, "-o", "json"])
        runs = _parse_airflow_json(raw)
        for run in runs:
            rid = str(run.get("run_id") or run.get("dag_run_id") or "")
            if rid and rid not in previous_run_ids:
                last_state = str(run.get("state") or "unknown")
                if last_state == "success":
                    return run
                if last_state == "failed":
                    raise LabError(f"Auto-triggered DAG {dag_id} run {rid} failed")
        time.sleep(3)
    raise LabError(f"Timed out waiting for Asset-triggered {dag_id} run (last state={last_state})")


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
    """Run cnpj_pipeline (demo 2026-11), Asset-triggered cnpj_mart_metrics, and audit DAG."""
    for dag_id in ("cnpj_pipeline", "cnpj_mart_metrics", "cnpj_isolated_audit"):
        _airflow_cli(paths, ["dags", "unpause", dag_id])

    metrics_runs_raw = _airflow_cli(paths, ["dags", "list-runs", "cnpj_mart_metrics", "-o", "json"])
    existing_metrics_runs = {
        str(r.get("run_id") or r.get("dag_run_id") or "")
        for r in _parse_airflow_json(metrics_runs_raw)
    }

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
    for required_prefix in ("dbt_warehouse", "publish_mart_asset"):
        if not any(str(tid).startswith(required_prefix) for tid in task_map):
            raise LabError(f"Expected task '{required_prefix}*' missing in {list(task_map)}")

    metrics_run = _wait_for_auto_dag_run(
        paths,
        "cnpj_mart_metrics",
        previous_run_ids=existing_metrics_runs,
        timeout_s=180,
    )
    metrics_run_id = str(metrics_run.get("run_id") or metrics_run.get("dag_run_id"))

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
        f"pipeline: cnpj_pipeline={pipeline_run_id}, cnpj_mart_metrics={metrics_run_id} (Asset), "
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


def _keda_worker_replicas(paths: LabPaths) -> tuple[int, int, int]:
    raw = _kubectl(
        paths,
        ["-n", "cnpj-intel", "get", "deployment", "keda-signal-worker", "-o", "json"],
    ).stdout
    dep = json.loads(raw)
    desired = int((dep.get("spec") or {}).get("replicas") or 0)
    status = dep.get("status") or {}
    actual = int(status.get("replicas") or 0)
    ready = int(status.get("readyReplicas") or 0)
    return desired, actual, ready


def _wait_keda_replicas(paths: LabPaths, expected: int, timeout_s: int) -> None:
    deadline = time.monotonic() + timeout_s
    last = (0, 0, 0)
    while time.monotonic() < deadline:
        last = _keda_worker_replicas(paths)
        if last == (expected, expected, expected):
            return
        time.sleep(3)
    raise LabError(f"Timed out waiting for keda-signal-worker replicas={expected}; last={last}")


def smoke_keda(paths: LabPaths) -> str:
    """Verify KEDA PostgreSQL scaler 0 -> 2 -> 0 autoscaling and 2 distinct worker consumers."""
    _kubectl(
        paths,
        [
            "-n",
            "cnpj-intel",
            "wait",
            "--for=condition=Ready",
            "scaledobject/keda-signal-worker",
            "--timeout=90s",
        ],
    )
    _wait_keda_replicas(paths, 0, 120)

    raw_ids = _psql(
        paths,
        "keda",
        "keda_queue",
        "INSERT INTO validation_jobs (archive_name, payload_bytes) "
        "VALUES ('smoke_empresas.zip', 1024), ('smoke_estab.zip', 2048) RETURNING id",
    )
    job_ids = [int(line.strip()) for line in raw_ids.splitlines() if line.strip()]
    if len(job_ids) != 2:
        raise LabError(f"Expected 2 inserted validation_jobs IDs, got {raw_ids!r}")
    psql_vars = {"id1": str(job_ids[0]), "id2": str(job_ids[1])}

    try:
        _wait_keda_replicas(paths, 2, 90)
        deadline = time.monotonic() + 120
        completed = ""
        while time.monotonic() < deadline:
            completed = _psql(
                paths,
                "keda",
                "keda_queue",
                "SELECT COUNT(*) || '|' || COUNT(DISTINCT consumer_name) "
                "FROM validation_jobs WHERE id IN (:id1, :id2) "
                "AND state = 'done' AND checksum IS NOT NULL AND finished_at IS NOT NULL",
                variables=psql_vars,
            )
            if completed == "2|2":
                break
            time.sleep(2)
        if completed != "2|2":
            raise LabError(f"Expected 2 completed jobs from 2 distinct pods, got {completed!r}")
        _wait_keda_replicas(paths, 0, 150)
    finally:
        _psql(
            paths,
            "keda",
            "keda_queue",
            "DELETE FROM validation_jobs WHERE id IN (:id1, :id2)",
            variables=psql_vars,
        )

    return f"keda: scaled 0 -> 2 -> 0 and processed job IDs {job_ids} across 2 distinct pods"


def smoke_observability(paths: LabPaths) -> str:
    """Verify Prometheus metrics, Grafana health/datasource/dashboards, alert, and log."""
    prom_url = "http://127.0.0.1:19090"
    graf_url = "http://127.0.0.1:13000"

    node_ready_query = 'sum(kube_node_status_condition{condition="Ready",status="true"})'
    required_metrics: dict[str, float] = {
        "cnpj_pipeline_mart_estabelecimentos": 0.0,
        "airflow_dagbag_size": 0.0,
        node_ready_query: 0.0,
        "pg_up": 0.0,
    }
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        for query, value in required_metrics.items():
            if value > 0:
                continue
            try:
                resp = httpx.get(
                    f"{prom_url}/api/v1/query",
                    params={"query": query},
                    timeout=10.0,
                )
                resp.raise_for_status()
                result = resp.json().get("data", {}).get("result", [])
                if result:
                    required_metrics[query] = float(result[0]["value"][1])
            except (httpx.HTTPError, KeyError, IndexError, ValueError):
                pass
        if all(value > 0 for value in required_metrics.values()):
            break
        time.sleep(5)
    pending = {query: value for query, value in required_metrics.items() if value <= 0}
    if pending:
        raise LabError(f"Expected Prometheus health metrics > 0, got {pending}")
    metric_value = required_metrics["cnpj_pipeline_mart_estabelecimentos"]
    dagbag_size = required_metrics["airflow_dagbag_size"]
    ready_nodes = required_metrics[node_ready_query]
    pg_up = required_metrics["pg_up"]

    pw_file = paths.secrets_dir / "grafana-admin-password"
    assert_no_symlinks(paths.local_dir, paths.secrets_dir, pw_file)
    if not pw_file.is_file():
        raise LabError(f"Missing Grafana password file: {pw_file}")
    grafana_pw = pw_file.read_text(encoding="utf-8").strip()

    with httpx.Client(timeout=10.0, auth=("admin", grafana_pw)) as client:
        health = client.get(f"{graf_url}/api/health")
        if health.status_code != 200:
            raise LabError(f"Grafana /api/health returned {health.status_code}")

        ds = client.get(f"{graf_url}/api/datasources/uid/prometheus")
        ds.raise_for_status()
        if ds.json().get("type") != "prometheus":
            raise LabError(f"Unexpected Grafana datasource payload: {ds.json()}")

        search = client.get(f"{graf_url}/api/search", params={"type": "dash-db"})
        search.raise_for_status()
        found_uids = {item.get("uid") for item in search.json()}
        expected_uids = {"cnpj-demo", "airflow-health", "kubernetes-health", "postgres-health"}
        missing_uids = expected_uids - found_uids
        if missing_uids:
            raise LabError(f"Grafana dashboards missing: {sorted(missing_uids)}")

    firing_name = ""
    alert_deadline = time.monotonic() + 90
    while time.monotonic() < alert_deadline:
        alerts_resp = httpx.get(f"{prom_url}/api/v1/alerts", timeout=10.0)
        alerts_resp.raise_for_status()
        alerts = alerts_resp.json().get("data", {}).get("alerts", [])
        firing = next(
            (
                item
                for item in alerts
                if item.get("state") == "firing"
                and item.get("labels", {}).get("alertname")
                in {"CnpjMartEstabelecimentosAtivos", "CnpjDemoVolumeAcimaDoLimiar"}
            ),
            None,
        )
        if firing is not None:
            firing_name = str(firing["labels"]["alertname"])
            break
        time.sleep(5)
    if not firing_name:
        raise LabError("Expected a firing Prometheus CNPJ alert, none found")

    assert_safe_local_tree(paths, paths.alerts_log)
    paths.alerts_log.parent.mkdir(parents=True, exist_ok=True)
    paths.alerts_log.parent.chmod(0o700)
    ts = dt.datetime.now(dt.UTC).isoformat()
    with paths.alerts_log.open("a", encoding="utf-8") as handle:
        handle.write(f"{ts} {firing_name} firing value={metric_value}\n")

    return (
        f"observability: metrics cnpj_pipeline_mart_estabelecimentos={metric_value}, "
        f"airflow_dagbag_size={dagbag_size}, ready_nodes={ready_nodes}, pg_up={pg_up}; "
        f"Grafana dashboards cnpj-demo, airflow-health, kubernetes-health, postgres-health OK, "
        f"alert={firing_name} logged to {paths.alerts_log}"
    )


def smoke_argo(paths: LabPaths) -> str:
    """Verify Argo CD UI 18443, Argo Workflows UI 12746, App-of-Apps, and Workflow smoke."""
    base_url = "http://127.0.0.1:18443"
    deadline = time.monotonic() + 60
    healthy = False
    while time.monotonic() < deadline:
        try:
            resp = httpx.get(f"{base_url}/healthz?full=true", timeout=10.0)
            if resp.status_code == 200:
                healthy = True
                break
        except httpx.HTTPError:
            pass
        time.sleep(2)
    if not healthy:
        raise LabError("Argo CD UI /healthz did not return HTTP 200 on http://127.0.0.1:18443")

    ver_resp = httpx.get(f"{base_url}/api/version", timeout=10.0)
    ver_resp.raise_for_status()
    ver_data = ver_resp.json()
    api_version = str(ver_data.get("Version") or ver_data.get("version") or "unknown")

    password = _argocd_admin_password(paths)
    try:
        session_resp = httpx.post(
            f"{base_url}/api/v1/session",
            json={"username": "admin", "password": password},
            timeout=10.0,
        )
    except httpx.HTTPError as exc:
        raise LabError("Argo CD /api/v1/session request failed") from exc
    if session_resp.status_code != 200:
        raise LabError(
            f"Argo CD /api/v1/session returned HTTP {session_resp.status_code} for admin"
        )
    try:
        session_data = session_resp.json()
    except ValueError as exc:
        raise LabError("Argo CD /api/v1/session returned invalid JSON") from exc
    token = session_data.get("token") if isinstance(session_data, dict) else None
    if not isinstance(token, str) or not token:
        raise LabError("Argo CD /api/v1/session response missing session token")

    raw = _kubectl(
        paths,
        ["-n", "argocd", "get", "applications.argoproj.io", "-o", "json"],
    ).stdout
    payload = json.loads(raw or "{}")
    names = {
        str(item.get("metadata", {}).get("name"))
        for item in payload.get("items", [])
        if isinstance(item, dict)
    }
    missing = sorted(set(ARGO_APPLICATIONS) - names)
    if missing:
        raise LabError(f"Argo CD Applications missing: {missing}")

    wf_ui_url = "http://127.0.0.1:12746"
    wf_deadline_ui = time.monotonic() + 60
    wf_ui_healthy = False
    while time.monotonic() < wf_deadline_ui:
        try:
            wf_resp = httpx.get(f"{wf_ui_url}/", timeout=10.0)
            if wf_resp.status_code == 200:
                wf_ui_healthy = True
                break
        except httpx.HTTPError:
            pass
        time.sleep(2)
    if not wf_ui_healthy:
        raise LabError(
            "Argo Workflows UI did not become healthy on http://127.0.0.1:12746 within 60s"
        )

    wf_ver_resp = httpx.get(f"{wf_ui_url}/api/v1/version", timeout=10.0)
    wf_ver_resp.raise_for_status()
    wf_ver_data = wf_ver_resp.json()
    wf_version = str(wf_ver_data.get("version") or wf_ver_data.get("Version") or "unknown")

    created = json.loads(
        _kubectl(
            paths,
            [
                "create",
                "-n",
                "argo",
                "-f",
                str(paths.root / "infra/argo/workflow-smoke.yaml"),
                "-o",
                "json",
            ],
        ).stdout
    )
    wf_name = str(created["metadata"]["name"])

    wf_deadline = time.monotonic() + 180
    phase = ""
    while time.monotonic() < wf_deadline:
        phase = _kubectl(
            paths,
            ["get", "workflow", wf_name, "-n", "argo", "-o", "jsonpath={.status.phase}"],
            check=False,
        ).stdout.strip()
        if phase == "Succeeded":
            break
        if phase in {"Failed", "Error"}:
            raise LabError(f"Argo Workflow {wf_name} ended in phase={phase}")
        time.sleep(2)
    if phase != "Succeeded":
        raise LabError(f"Argo Workflow {wf_name} did not succeed within 180s (phase={phase!r})")

    pod_names = _kubectl(
        paths,
        [
            "get",
            "pods",
            "-n",
            "argo",
            "-l",
            f"workflows.argoproj.io/workflow={wf_name}",
            "-o",
            "jsonpath={.items[*].metadata.name}",
        ],
    ).stdout.split()
    if len(pod_names) < 3:
        raise LabError(f"Expected >= 3 pods for DAG Workflow {wf_name}, got {pod_names}")

    combined_logs = "\n".join(
        _kubectl(paths, ["logs", "-n", "argo", pod_name, "-c", "main"]).stdout
        for pod_name in pod_names
    )
    if "argo-workflows-local-proof: ok" not in combined_logs:
        raise LabError(
            f"Expected proof line missing from workflow pods {pod_names} logs: {combined_logs!r}"
        )

    return (
        f"argo: Argo CD {api_version} healthy; admin login OK; "
        f"{len(ARGO_APPLICATIONS)} Applications present; "
        f"Argo Workflows {wf_version} UI OK; "
        f"Workflow {wf_name} Succeeded (proof ok)"
    )


def _argocd_admin_password(paths: LabPaths) -> str:
    """Read and base64-decode the initial Argo CD admin password from the cluster."""
    proc = _kubectl(
        paths,
        [
            "-n",
            "argocd",
            "get",
            "secret",
            "argocd-initial-admin-secret",
            "-o",
            "jsonpath={.data.password}",
        ],
        check=False,
        timeout=30,
    )
    encoded = (proc.stdout or "").strip()
    if proc.returncode != 0 or not encoded:
        raise LabError("argocd-initial-admin-secret password is missing or empty")
    try:
        decoded = base64.b64decode(encoded, validate=True).decode("utf-8")
    except (binascii.Error, UnicodeDecodeError, ValueError) as exc:
        raise LabError("argocd-initial-admin-secret password is not valid base64 UTF-8") from exc
    if not decoded:
        raise LabError("argocd-initial-admin-secret password decoded to empty")
    return decoded


def run_smoke(paths: LabPaths, target: SmokeTarget = "all") -> list[str]:
    """Run one or all smoke targets and return summary lines."""
    verify_kubeconfig(paths.kubeconfig)
    selected = list(SMOKE_TARGETS) if target == "all" else [target]
    runners = {
        "warehouse": smoke_warehouse,
        "airflow": smoke_airflow,
        "pipeline": smoke_pipeline,
        "backfill": smoke_backfill,
        "keda": smoke_keda,
        "observability": smoke_observability,
        "argo": smoke_argo,
    }
    summaries: list[str] = []
    for name in selected:
        summaries.append(runners[name](paths))
    return summaries
