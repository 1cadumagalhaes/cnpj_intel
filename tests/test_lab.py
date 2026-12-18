"""Isolated unit tests for cnpj_intel.lab.{preflight,cluster,secrets,deploy,smoke} (Aula 5)."""

from __future__ import annotations

import base64
import json
import stat
import subprocess
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from cnpj_intel.lab import cli as lab_cli
from cnpj_intel.lab import cluster as lab_cluster
from cnpj_intel.lab import deploy as lab_deploy
from cnpj_intel.lab import smoke as lab_smoke
from cnpj_intel.lab import tailnet as lab_tailnet
from cnpj_intel.lab.cluster import build_and_push_image, render_k3d_config
from cnpj_intel.lab.config import (
    KUBE_CLUSTER,
    KUBE_CONTEXT,
    KUBE_USER,
    LOCAL_URLS,
    LabError,
    LabPaths,
    repo_identity,
)
from cnpj_intel.lab.deploy import VALID_MODULES, deploy_airflow, resolve_modules
from cnpj_intel.lab.preflight import (
    DEFAULT_PORTS,
    check_binaries,
    check_docker_daemon,
    check_inotify,
    check_ports,
    check_repo_filesystem,
    detect_wsl2,
)
from cnpj_intel.lab.secrets import (
    SECRET_GENERATORS,
    build_airflow_secrets,
    build_postgres_exporter_secret,
    build_warehouse_secrets,
    ensure_local_secrets,
)
from cnpj_intel.lab.smoke import (
    SMOKE_TARGETS,
    run_native_backfill,
    run_smoke,
    smoke_airflow,
    smoke_argo,
    smoke_backfill,
    smoke_observability,
    smoke_pipeline,
    smoke_warehouse,
)
from cnpj_intel.lab.tailnet import (
    disable_serve,
    enable_serve,
    ports_for_modules,
    tailnet_dns_name,
    tailnet_urls,
)


def _proc(
    returncode: int = 0, stdout: str = "", stderr: str = ""
) -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(
        args=["cmd"], returncode=returncode, stdout=stdout, stderr=stderr
    )


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Linux version 6.8.0-generic (gcc)", False),
        ("Linux version 5.15.167.4-microsoft-standard-WSL2", True),
        ("Linux version 6.6.0-WSL2", True),
    ],
)
def test_detect_wsl2(text: str, expected: bool) -> None:
    assert detect_wsl2(text) is expected


def test_check_repo_filesystem(tmp_path: Path) -> None:
    assert check_repo_filesystem(Path("/mnt/c/work/repo"), is_wsl2=True).status == "fail"
    assert check_repo_filesystem(Path("/mnt/c/work/repo"), is_wsl2=False).status == "ok"
    assert check_repo_filesystem(tmp_path, is_wsl2=True).status == "ok"
    assert check_repo_filesystem(tmp_path, is_wsl2=False).status == "ok"


def test_check_binaries_missing_tools_point_to_bootstrap_scripts() -> None:
    """A missing tool must name the repo bootstrap that installs it."""

    def only_docker(name: str) -> str | None:
        return "/usr/bin/docker" if name == "docker" else None

    by_name = {item.name: item for item in check_binaries(which_fn=only_docker)}

    for binary in ("k3d", "kubectl", "helm"):
        assert by_name[f"bin:{binary}"].status == "fail"
        assert "02-install-k8s-tools.sh" in by_name[f"bin:{binary}"].detail
    assert "02-install-k8s-tools.sh" not in by_name["bin:docker"].detail
    assert "02-install-k8s-tools.sh" not in by_name["bin:git"].detail
    assert "02-install-k8s-tools.sh" in by_name["bin:kubeconform"].detail
    assert "03-install-python-dbt.sh" in by_name["bin:dbt"].detail


def test_check_binaries_wsl_interop_and_optional_tools() -> None:
    def all_linux_with_fusion(name: str) -> str | None:
        return f"/usr/local/bin/{name}"

    res_ok = check_binaries(
        which_fn=all_linux_with_fusion,
        is_wsl2=True,
        run_fn=lambda _cmd, **_kw: _proc(0, stdout="dbt 2.0.18\n"),
    )
    assert all(item.status == "ok" for item in res_ok)

    res_core = check_binaries(
        which_fn=all_linux_with_fusion,
        is_wsl2=True,
        run_fn=lambda _cmd, **_kw: _proc(0, stdout="Core:\n  - installed: 1.9.0\n"),
    )
    core_by_name = {item.name: item for item in res_core}
    assert core_by_name["bin:dbt"].status == "warn"
    assert "dbt-fusion was not detected" in core_by_name["bin:dbt"].detail

    def wsl_exe_and_missing_optional(name: str) -> str | None:
        if name == "kubectl":
            return "/mnt/c/Program Files/kubectl.exe"
        if name in {"kubeconform", "dbt"}:
            return None
        return f"/usr/bin/{name}"

    res_mixed = check_binaries(which_fn=wsl_exe_and_missing_optional, is_wsl2=True)
    by_name = {item.name: item for item in res_mixed}
    assert by_name["bin:kubectl"].status == "fail"
    assert "Windows executable" in by_name["bin:kubectl"].detail
    assert by_name["bin:kubeconform"].status == "warn"
    assert by_name["bin:dbt"].status == "warn"
    assert by_name["bin:docker"].status == "ok"


def test_check_docker_daemon_variants() -> None:
    unreachable = check_docker_daemon(run_fn=lambda _cmd, **_kw: _proc(1, stderr="cannot connect"))
    assert len(unreachable) == 1
    assert unreachable[0].status == "fail"

    low_mem_payload = json.dumps({"MemTotal": 4 * 1024**3, "Architecture": "x86_64"})
    low_mem = check_docker_daemon(run_fn=lambda _cmd, **_kw: _proc(0, stdout=low_mem_payload))
    by_name = {item.name: item for item in low_mem}
    assert by_name["docker_daemon"].status == "ok"
    assert by_name["docker_memory"].status == "warn"
    assert ".wslconfig" in by_name["docker_memory"].detail
    assert by_name["docker_arch"].status == "ok"
    assert "amd64" in by_name["docker_arch"].detail

    ok_payload = json.dumps({"MemTotal": 8 * 1024**3, "Architecture": "aarch64"})
    ok_res = check_docker_daemon(run_fn=lambda _cmd, **_kw: _proc(0, stdout=ok_payload))
    by_name_ok = {item.name: item for item in ok_res}
    assert by_name_ok["docker_memory"].status == "ok"
    assert "arm64" in by_name_ok["docker_arch"].detail


def test_check_inotify() -> None:
    low = check_inotify(read_text_fn=lambda p: "128\n" if "instances" in p.name else "8192\n")
    assert low.status == "warn"

    high = check_inotify(read_text_fn=lambda p: "512\n" if "instances" in p.name else "524288\n")
    assert high.status == "ok"

    def raise_oserror(_path: Path) -> str:
        raise OSError("unreadable")

    skipped = check_inotify(read_text_fn=raise_oserror)
    assert skipped.status == "ok"


def test_check_ports() -> None:
    down = check_ports(
        (18080, 18081),
        cluster_running_fn=lambda: False,
        bind_fn=lambda port: port != 18080,
    )
    assert down[0].status == "fail"
    assert down[1].status == "ok"

    up = check_ports(
        (18080, 18081),
        cluster_running_fn=lambda: True,
        bind_fn=lambda port: port != 18080,
    )
    assert up[0].status == "ok"
    assert "running" in up[0].detail
    assert up[1].status == "ok"


def test_repo_identity_and_render_k3d_config(tmp_path: Path) -> None:
    rid = repo_identity(tmp_path)
    assert len(rid) == 16
    assert int(rid, 16) >= 0
    assert repo_identity(tmp_path) == rid

    dags_dir = tmp_path / "dags"
    git_dir = tmp_path / "git-origin"
    dags_dir.mkdir()
    git_dir.mkdir()
    template = Path(__file__).resolve().parents[1] / "infra" / "k3d" / "cluster.yaml"
    output = tmp_path / "out" / "cluster.yaml"

    rendered_path = render_k3d_config(template, output, tmp_path, dags_dir, git_dir, rid)
    text = rendered_path.read_text(encoding="utf-8")
    assert "__DAGS_PATH__" not in text
    assert "__GIT_ORIGIN_PATH__" not in text
    assert "__REPO_ID__" not in text
    assert str(dags_dir.resolve()) in text
    assert str(git_dir.resolve()) in text
    assert f"cnpj-intel.lab/repo={rid}" in text

    bad_dags = tmp_path / "bad:dir"
    bad_dags.mkdir()
    with pytest.raises(LabError, match="Unsupported character"):
        render_k3d_config(template, output, tmp_path, bad_dags, git_dir, rid)

    bad_template = tmp_path / "bad-cluster.yaml"
    bad_template.write_text("kind: Simple\n", encoding="utf-8")
    with pytest.raises(LabError, match="Expected placeholder"):
        render_k3d_config(bad_template, output, tmp_path, dags_dir, git_dir, rid)


def test_normalize_merge_and_remove_default_kubeconfig(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = yaml.safe_dump(
        {
            "apiVersion": "v1",
            "kind": "Config",
            "clusters": [
                {
                    "name": "weird-cluster",
                    "cluster": {"server": "https://0.0.0.0:12345"},
                }
            ],
            "contexts": [
                {
                    "name": "weird-context",
                    "context": {"cluster": "weird-cluster", "user": "weird-user"},
                }
            ],
            "users": [
                {
                    "name": "weird-user",
                    "user": {"client-certificate-data": "cert", "client-key-data": "key"},
                }
            ],
            "current-context": "weird-context",
        }
    )
    normalized = yaml.safe_load(lab_cluster._normalize_kubeconfig(raw))
    assert normalized["current-context"] == KUBE_CONTEXT
    assert [c["name"] for c in normalized["clusters"]] == ["k3d-cnpj-intel"]
    assert [c["name"] for c in normalized["contexts"]] == [KUBE_CONTEXT]
    assert [u["name"] for u in normalized["users"]] == ["admin@k3d-cnpj-intel"]
    assert normalized["contexts"][0]["context"] == {
        "cluster": "k3d-cnpj-intel",
        "user": "admin@k3d-cnpj-intel",
    }

    paths = LabPaths.from_root(tmp_path)
    paths.kubeconfig.parent.mkdir(parents=True)
    paths.kubeconfig.write_text(yaml.safe_dump(normalized), encoding="utf-8")
    monkeypatch.setattr(lab_cluster, "verify_kubeconfig", lambda _kc: None)

    target = tmp_path / "kube" / "config"
    target.parent.mkdir()
    target.write_text(
        yaml.safe_dump(
            {
                "apiVersion": "v1",
                "kind": "Config",
                "clusters": [{"name": "other", "cluster": {"server": "https://other:6443"}}],
                "contexts": [
                    {"name": "other", "context": {"cluster": "other", "user": "other-user"}}
                ],
                "users": [{"name": "other-user", "user": {"token": "abc"}}],
                "current-context": "other",
            }
        ),
        encoding="utf-8",
    )

    written = lab_cluster.configure_default_kubeconfig(paths, target=target)
    assert written == target
    merged = yaml.safe_load(target.read_text(encoding="utf-8"))
    assert merged["current-context"] == KUBE_CONTEXT
    assert [c["name"] for c in merged["clusters"]] == ["other", "k3d-cnpj-intel"]
    assert [c["name"] for c in merged["contexts"]] == ["other", KUBE_CONTEXT]
    assert [u["name"] for u in merged["users"]] == ["other-user", "admin@k3d-cnpj-intel"]
    assert target.stat().st_mode & 0o777 == 0o600

    lab_cluster.configure_default_kubeconfig(paths, target=target)
    merged_again = yaml.safe_load(target.read_text(encoding="utf-8"))
    assert len(merged_again["clusters"]) == 2
    assert len(merged_again["contexts"]) == 2
    assert len(merged_again["users"]) == 2

    assert lab_cluster.remove_default_kubeconfig(paths, target=target) is True
    cleaned = yaml.safe_load(target.read_text(encoding="utf-8"))
    # The lab stole 'other' on configure; removing the lab entries gives it back.
    assert cleaned["current-context"] == "other"
    assert [c["name"] for c in cleaned["clusters"]] == ["other"]
    assert [c["name"] for c in cleaned["contexts"]] == ["other"]
    assert [u["name"] for u in cleaned["users"]] == ["other-user"]
    assert not paths.previous_context.exists()
    assert lab_cluster.remove_default_kubeconfig(paths, target=target) is False


def test_remove_default_kubeconfig_restores_saved_context(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`down` must hand kubectl back its previous context, not leave it blank."""
    paths = LabPaths.from_root(tmp_path)
    monkeypatch.setattr(lab_cluster, "verify_kubeconfig", lambda _kc: None)
    paths.kubeconfig.parent.mkdir(parents=True)
    paths.kubeconfig.write_text(
        yaml.safe_dump(
            {
                "apiVersion": "v1",
                "kind": "Config",
                "clusters": [{"name": KUBE_CLUSTER, "cluster": {"server": "https://k3d:6443"}}],
                "contexts": [
                    {
                        "name": KUBE_CONTEXT,
                        "context": {"cluster": KUBE_CLUSTER, "user": KUBE_USER},
                    }
                ],
                "users": [{"name": KUBE_USER, "user": {"token": "lab"}}],
                "current-context": KUBE_CONTEXT,
            }
        ),
        encoding="utf-8",
    )

    def write_target(current: str) -> Path:
        target = tmp_path / f"kube-{current}" / "config"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(
            yaml.safe_dump(
                {
                    "apiVersion": "v1",
                    "kind": "Config",
                    "clusters": [{"name": "gke", "cluster": {"server": "https://gke:6443"}}],
                    "contexts": [
                        {"name": "gke", "context": {"cluster": "gke", "user": "gke-user"}}
                    ],
                    "users": [{"name": "gke-user", "user": {"token": "abc"}}],
                    "current-context": current,
                }
            ),
            encoding="utf-8",
        )
        return target

    # First `up` saves the user's real context; a second `up` must not overwrite it.
    target = write_target("gke")
    lab_cluster.configure_default_kubeconfig(paths, target=target)
    assert paths.previous_context.read_text(encoding="utf-8").strip() == "gke"
    assert paths.previous_context.stat().st_mode & 0o777 == 0o600
    lab_cluster.configure_default_kubeconfig(paths, target=target)
    assert paths.previous_context.read_text(encoding="utf-8").strip() == "gke"

    # `down` restores 'gke' instead of leaving an empty current-context.
    assert lab_cluster.remove_default_kubeconfig(paths, target=target) is True
    restored = yaml.safe_load(target.read_text(encoding="utf-8"))
    assert restored["current-context"] == "gke"
    assert [c["name"] for c in restored["contexts"]] == ["gke"]
    assert not paths.previous_context.exists()

    # Saved context deleted by hand: fall back to an empty current-context.
    stale = write_target("gke")
    lab_cluster.configure_default_kubeconfig(paths, target=stale)
    assert paths.previous_context.exists()
    config = yaml.safe_load(stale.read_text(encoding="utf-8"))
    config["contexts"] = [item for item in config["contexts"] if item["name"] != "gke"]
    stale.write_text(yaml.safe_dump(config), encoding="utf-8")
    assert lab_cluster.remove_default_kubeconfig(paths, target=stale) is True
    assert yaml.safe_load(stale.read_text(encoding="utf-8"))["current-context"] == ""


def test_write_and_remove_env_file_preserves_other_entries(tmp_path: Path) -> None:
    paths = LabPaths.from_root(tmp_path)
    env_path = paths.env_file
    env_path.write_text("FOO=bar\n", encoding="utf-8")

    written = lab_cluster.write_env_file(paths)
    assert written == env_path
    text = env_path.read_text(encoding="utf-8")
    assert "FOO=bar" in text
    assert text.count(lab_cluster.ENV_BLOCK_BEGIN) == 1
    assert text.count(lab_cluster.ENV_BLOCK_END) == 1
    assert f'export KUBECONFIG="{paths.kubeconfig}"' in text
    assert env_path.stat().st_mode & 0o777 == 0o600

    lab_cluster.write_env_file(paths)
    assert env_path.read_text(encoding="utf-8") == text

    assert lab_cluster.remove_env_file(paths) is True
    assert env_path.read_text(encoding="utf-8") == "FOO=bar\n"
    assert lab_cluster.remove_env_file(paths) is False

    env_path.unlink()
    lab_cluster.write_env_file(paths)
    assert env_path.is_file()
    assert lab_cluster.remove_env_file(paths) is True
    assert not env_path.exists()


def test_secrets_generation_and_payload_builders(tmp_path: Path) -> None:
    secrets_dir = tmp_path / "secrets"
    first = ensure_local_secrets(secrets_dir)
    assert set(first.keys()) == set(SECRET_GENERATORS.keys())

    for filename, value in first.items():
        path = secrets_dir / filename
        assert path.is_file()
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
        raw = path.read_text(encoding="utf-8")
        assert not raw.endswith("\n")
        assert raw == value

    # Valid URL-safe base64 32-byte Fernet key and 64-char hex encryption key.
    fernet_raw = base64.urlsafe_b64decode(first["airflow-fernet-key"].encode("ascii"))
    assert len(fernet_raw) == 32
    assert len(first["whodb-encryption-key"]) == 64
    int(first["whodb-encryption-key"], 16)

    # Idempotent across calls.
    second = ensure_local_secrets(secrets_dir)
    assert second == first

    warehouse_secrets = build_warehouse_secrets(first)
    assert set(warehouse_secrets.keys()) == {"postgres-bootstrap", "whodb-profiles"}
    profiles = json.loads(warehouse_secrets["whodb-profiles"]["postgres"])
    assert [p["alias"] for p in profiles] == ["warehouse", "airflow", "keda_queue"]
    assert warehouse_secrets["whodb-profiles"]["encryption-key"] == first["whodb-encryption-key"]

    airflow_secrets = build_airflow_secrets(first)
    assert set(airflow_secrets.keys()) == {
        "airflow-metadata",
        "airflow-warehouse-conn",
        "airflow-admin-auth",
        "airflow-fernet",
        "airflow-api-secret",
        "airflow-jwt-secret",
        "airflow-webserver-secret",
    }
    auth_json = json.loads(airflow_secrets["airflow-admin-auth"]["simple-auth-passwords.json"])
    assert auth_json == {"admin": first["airflow-admin-password"]}

    exporter_secret = build_postgres_exporter_secret(first)
    assert set(exporter_secret.keys()) == {"dsn"}
    assert exporter_secret["dsn"] == (
        f"postgresql://postgres:{first['postgres-password']}"
        "@postgres.data.svc.cluster.local:5432/postgres?sslmode=disable"
    )
    special = build_postgres_exporter_secret({"postgres-password": "p@ss/w:rd#1"})
    assert special["dsn"].startswith("postgresql://postgres:p%40ss%2Fw%3Ard%231@")


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("core", ["warehouse", "airflow"]),
        ("warehouse", ["warehouse"]),
        ("airflow", ["airflow"]),
        ("fundamentals,warehouse", ["warehouse", "fundamentals"]),
        (["observability", "airflow"], ["airflow", "observability"]),
        (["argo", "fundamentals", "core"], ["warehouse", "airflow", "fundamentals", "argo"]),
        ("", ["warehouse", "airflow"]),
    ],
)
def test_resolve_modules_valid(raw: str | list[str], expected: list[str]) -> None:
    assert VALID_MODULES == ("warehouse", "airflow", "fundamentals", "observability", "argo")
    assert resolve_modules(raw) == expected


@pytest.mark.parametrize("bad_module", ["keda", "all", "unknown"])
def test_resolve_modules_rejects_unknown_or_future(bad_module: str) -> None:
    with pytest.raises(LabError, match="Unknown module"):
        resolve_modules(f"warehouse,{bad_module}")


def test_deploy_airflow_overrides_all_image_tags(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = LabPaths.from_root(tmp_path)
    secrets = ensure_local_secrets(tmp_path / "secrets")
    captured_cmds: list[list[str]] = []

    monkeypatch.setattr(lab_deploy, "_ensure_namespace", lambda _paths, _ns: None)
    monkeypatch.setattr(lab_deploy, "apply_k8s_secret", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(lab_deploy, "_rollout_status", lambda *_args, **_kwargs: None)

    def fake_run_cmd(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        captured_cmds.append(list(cmd))
        return _proc(0)

    monkeypatch.setattr(lab_deploy, "run_cmd", fake_run_cmd)

    deploy_airflow(paths, secrets, "sha-abc1234", git_bundle=True)

    helm_upgrade = next(cmd for cmd in captured_cmds if cmd[:3] == ["helm", "upgrade", "--install"])
    set_pairs = [helm_upgrade[i + 1] for i, flag in enumerate(helm_upgrade) if flag == "--set"]
    assert "defaultAirflowTag=sha-abc1234" in set_pairs
    assert "images.airflow.tag=sha-abc1234" in set_pairs
    assert "images.pod_template.tag=sha-abc1234" in set_pairs
    assert str(paths.root / "infra/airflow/values-git-bundle.yaml") in helm_upgrade


def test_smoke_targets_orders_backfill_after_pipeline() -> None:
    assert SMOKE_TARGETS.index("backfill") == SMOKE_TARGETS.index("pipeline") + 1
    assert SMOKE_TARGETS == (
        "warehouse",
        "airflow",
        "pipeline",
        "backfill",
        "observability",
        "argo",
    )


def test_smoke_warehouse_and_airflow(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    paths = LabPaths.from_root(tmp_path)
    monkeypatch.setattr(lab_smoke, "verify_kubeconfig", lambda _kc: None)

    def fake_psql(_paths: LabPaths, _user: str, _db: str, query: str, **_kw: object) -> str:
        if "pg_roles" in query:
            return "airflow\nkeda\nwarehouse"
        if "pg_database" in query:
            return "airflow\nkeda_queue\nwarehouse"
        raise AssertionError(f"Unexpected query: {query}")

    class _FakeResp:
        status_code = 200

    monkeypatch.setattr(lab_smoke, "_psql", fake_psql)
    monkeypatch.setattr(lab_smoke.httpx, "get", lambda *_a, **_kw: _FakeResp())

    summaries = run_smoke(paths, target="warehouse")
    assert summaries == ["warehouse: Postgres roles/databases OK; WhoDB HTTP 200"]

    monkeypatch.setattr(lab_smoke, "_psql", lambda *_a, **_kw: "warehouse")
    with pytest.raises(LabError, match="Expected Postgres roles"):
        smoke_warehouse(paths)

    triggered_run_ids: list[str] = []

    def fake_airflow_cli(_paths: LabPaths, args: list[str], **_kw: object) -> str:
        if args[:2] == ["dags", "list-import-errors"]:
            return "[]"
        if args[:2] == ["dags", "trigger"]:
            idx = args.index("--run-id")
            triggered_run_ids.append(args[idx + 1])
            return "[]"
        if args[:2] == ["dags", "list-runs"]:
            return json.dumps([{"run_id": triggered_run_ids[-1], "state": "success"}])
        return "[]"

    monkeypatch.setattr(lab_smoke, "_airflow_cli", fake_airflow_cli)
    monkeypatch.setattr(lab_smoke.time, "sleep", lambda _s: None)
    airflow_summary = smoke_airflow(paths)
    assert "0 import errors" in airflow_summary
    assert "synthetic_smoke" in airflow_summary


def test_smoke_pipeline_checks_tasks_marts_and_isolated_audit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = LabPaths.from_root(tmp_path)
    triggered: list[tuple[str, str]] = []

    def fake_airflow_cli(_paths: LabPaths, args: list[str], **_kw: object) -> str:
        if args[:2] == ["dags", "trigger"]:
            dag_id = args[2]
            run_id = args[args.index("--run-id") + 1]
            triggered.append((dag_id, run_id))
            return "[]"
        if args[:2] == ["dags", "list-runs"]:
            dag_id = args[2]
            run_id = next(rid for d, rid in reversed(triggered) if d == dag_id)
            return json.dumps([{"run_id": run_id, "state": "success"}])
        if args[:2] == ["tasks", "states-for-dag-run"]:
            return json.dumps(
                [
                    {"task_id": "resolve_sources", "state": "success"},
                    {"task_id": "load_raw_archive", "state": "success"},
                    {"task_id": "dbt_warehouse.dbt_producer_watcher", "state": "success"},
                    {"task_id": "dbt_warehouse.dbt_test", "state": "success"},
                ]
            )
        return "[]"

    def fake_psql(_paths: LabPaths, _user: str, _db: str, query: str, **_kw: object) -> str:
        if "fct_mercado_cnpj" in query:
            return "25"
        if "COUNT(*)" in query and "dim_uf_resumo" in query:
            return "22"
        if "SUM(estabelecimentos)" in query:
            return "2000"
        raise AssertionError(f"Unexpected query: {query}")

    monkeypatch.setattr(lab_smoke, "_airflow_cli", fake_airflow_cli)
    monkeypatch.setattr(lab_smoke, "_psql", fake_psql)
    monkeypatch.setattr(lab_smoke.time, "sleep", lambda _s: None)

    summary = smoke_pipeline(paths)
    assert [d for d, _ in triggered] == ["cnpj_pipeline", "cnpj_isolated_audit"]
    assert "fct=25, uf=22, estab_sum=2000" in summary


@pytest.mark.parametrize(
    ("from_date", "to_date", "max_active_runs"),
    [
        ("2026-13-01", "2026-10-01", 1),
        ("2026-09-01", "not-a-date", 1),
        ("20260901", "2026-10-01", 1),
        ("2026-10-01", "2026-09-01", 1),
        ("2026-09-01", "2026-10-01", 0),
    ],
)
def test_run_native_backfill_validates_inputs(
    tmp_path: Path, from_date: str, to_date: str, max_active_runs: int
) -> None:
    paths = LabPaths.from_root(tmp_path)
    with pytest.raises(LabError):
        run_native_backfill(
            paths,
            from_date=from_date,
            to_date=to_date,
            max_active_runs=max_active_runs,
        )


def test_run_native_backfill_dry_run_skips_unpause_and_polling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = LabPaths.from_root(tmp_path)
    calls: list[list[str]] = []

    def fake_airflow_cli(_paths: LabPaths, args: list[str], **_kwargs: object) -> str:
        calls.append(list(args))
        return "Dry run complete"

    monkeypatch.setattr(lab_smoke, "_airflow_cli", fake_airflow_cli)

    summary = run_native_backfill(
        paths,
        from_date="2026-09-01",
        to_date="2026-10-01",
        mode="demo",
        dry_run=True,
    )

    assert len(calls) == 1
    assert calls[0][:2] == ["backfill", "create"]
    assert "2026-09-01T00:00:00Z" in calls[0]
    assert "2026-10-01T23:59:59Z" in calls[0]
    assert "--dry-run" in calls[0]
    assert "--dag-run-conf" in calls[0]
    assert "--run-on-latest-version" not in calls[0]
    assert "--no-run-on-latest-version" not in calls[0]
    assert "Dry run complete" in summary


@pytest.mark.parametrize(
    ("run_on_latest_version", "expected_flag", "unexpected_flag"),
    [
        (True, "--run-on-latest-version", "--no-run-on-latest-version"),
        (False, "--no-run-on-latest-version", "--run-on-latest-version"),
    ],
)
def test_run_native_backfill_run_on_latest_version_flags(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    run_on_latest_version: bool,
    expected_flag: str,
    unexpected_flag: str,
) -> None:
    paths = LabPaths.from_root(tmp_path)
    calls: list[list[str]] = []

    def fake_airflow_cli(_paths: LabPaths, args: list[str], **_kwargs: object) -> str:
        calls.append(list(args))
        return "Dry run complete"

    monkeypatch.setattr(lab_smoke, "_airflow_cli", fake_airflow_cli)

    run_native_backfill(
        paths,
        run_on_latest_version=run_on_latest_version,
        dry_run=True,
    )

    assert len(calls) == 1
    assert expected_flag in calls[0]
    assert unexpected_flag not in calls[0]


def test_run_native_backfill_wait_handles_tz_offset_and_fails_fast(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = LabPaths.from_root(tmp_path)
    calls: list[list[str]] = []
    poll_responses = iter(
        [
            json.dumps(
                [
                    {
                        "run_id": "backfill__2026-09",
                        "logical_date": "2026-09-01T03:00:00+00:00",
                        "state": "success",
                    },
                    {
                        "run_id": "backfill__2026-10",
                        "logical_date": "2026-10-01T03:00:00+00:00",
                        "state": "running",
                    },
                ]
            ),
            json.dumps(
                [
                    {
                        "run_id": "backfill__2026-09",
                        "logical_date": "2026-09-01T03:00:00+00:00",
                        "state": "success",
                    },
                    {
                        "run_id": "backfill__2026-10",
                        "logical_date": "2026-10-01T03:00:00+00:00",
                        "state": "success",
                    },
                ]
            ),
        ]
    )

    def fake_airflow_cli(_paths: LabPaths, args: list[str], **_kwargs: object) -> str:
        calls.append(list(args))
        if args[:2] == ["dags", "list-runs"]:
            return next(poll_responses)
        return "created"

    monkeypatch.setattr(lab_smoke, "_airflow_cli", fake_airflow_cli)
    monkeypatch.setattr(lab_smoke.time, "sleep", lambda _s: None)

    summary = run_native_backfill(
        paths,
        from_date="2026-09-01",
        to_date="2026-10-01",
        wait=True,
        timeout_s=60,
    )
    assert calls[0] == ["dags", "unpause", "cnpj_pipeline"]
    assert calls[1][:2] == ["backfill", "create"]
    assert "months=2026-09,2026-10 succeeded" in summary

    def fail_fast_cli(_paths: LabPaths, args: list[str], **_kwargs: object) -> str:
        if args[:2] == ["dags", "list-runs"]:
            return json.dumps(
                [
                    {
                        "run_id": "backfill__2026-09",
                        "logical_date": "2026-09-01T03:00:00+00:00",
                        "state": "failed",
                    },
                ]
            )
        return "created"

    monkeypatch.setattr(lab_smoke, "_airflow_cli", fail_fast_cli)
    with pytest.raises(LabError, match="2026-09 failed"):
        run_native_backfill(
            paths,
            from_date="2026-09-01",
            to_date="2026-10-01",
            wait=True,
            timeout_s=60,
        )


def test_smoke_backfill_reconciles_three_months(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = LabPaths.from_root(tmp_path)
    monkeypatch.setattr(
        lab_smoke,
        "run_native_backfill",
        lambda *_args, **_kwargs: "backfill (cnpj_pipeline 2026-09-01..2026-10-01, mode=demo): ok",
    )
    monkeypatch.setattr(
        lab_smoke,
        "_psql",
        lambda *_args, **_kwargs: "2026-09=2000\n2026-10=2000\n2026-11=2000",
    )

    summary = smoke_backfill(paths)
    assert "6000" in summary

    monkeypatch.setattr(
        lab_smoke,
        "_psql",
        lambda *_args, **_kwargs: "2026-09=2000\n2026-11=2000",
    )
    with pytest.raises(LabError, match="reconciliation mismatch"):
        smoke_backfill(paths)


def test_parse_airflow_json_ignores_warning_banner() -> None:
    raw = (
        "2026-12-10T03:54:39Z [warning  ] Could not import graphviz.\n"
        "Run `pip install graphviz` [py.warnings]\n"
        '[{"dag_id": "cnpj_pipeline", "state": "success"}]\n'
    )
    assert lab_smoke._parse_airflow_json(raw) == [{"dag_id": "cnpj_pipeline", "state": "success"}]
    assert lab_smoke._parse_airflow_json("") == []


def test_psql_uses_stdin_when_variables_provided(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = LabPaths.from_root(tmp_path)
    captured: list[tuple[list[str], str | None]] = []

    def fake_kubectl(
        _paths: LabPaths, args: list[str], *, input_text: str | None = None, **_kwargs: object
    ) -> subprocess.CompletedProcess[str]:
        captured.append((list(args), input_text))
        return _proc(0, stdout="2|2\n")

    monkeypatch.setattr(lab_smoke, "_kubectl", fake_kubectl)

    out = lab_smoke._psql(
        paths,
        "keda",
        "keda_queue",
        "SELECT COUNT(*) FROM validation_jobs WHERE id IN (:id1, :id2)",
        variables={"id1": "1", "id2": "2"},
    )
    assert out == "2|2"
    args, input_text = captured[0]
    assert args[:2] == ["exec", "-i"]
    assert args[-2:] == ["-f", "-"]
    assert input_text == "SELECT COUNT(*) FROM validation_jobs WHERE id IN (:id1, :id2);\n"


class _FakeResponse:
    def __init__(self, payload: object, status_code: int = 200) -> None:
        self._payload = payload
        self.status_code = status_code

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise AssertionError(f"unexpected status {self.status_code}")

    def json(self) -> object:
        return self._payload


def _query_payload(value: str) -> dict[str, object]:
    return {"data": {"result": [{"value": [0, value]}]}}


def test_deploy_observability_applies_all_manifests_and_restarts_prometheus(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = LabPaths.from_root(tmp_path)
    secrets = {"grafana-admin-password": "pw", "postgres-password": "pgpw"}
    kubectl_args: list[list[str]] = []
    rollouts: list[tuple[str, str]] = []
    run_cmds: list[list[str]] = []
    secrets_applied: list[str] = []

    monkeypatch.setattr(
        lab_deploy,
        "_kubectl",
        lambda _paths, args, **_kwargs: kubectl_args.append(list(args)) or _proc(0),
    )
    monkeypatch.setattr(
        lab_deploy,
        "_rollout_status",
        lambda _paths, ns, resource, **_kwargs: rollouts.append((ns, resource)),
    )
    monkeypatch.setattr(
        lab_deploy, "run_cmd", lambda cmd, **_kwargs: run_cmds.append(list(cmd)) or _proc(0)
    )
    monkeypatch.setattr(
        lab_deploy,
        "apply_k8s_secret",
        lambda _kubeconfig, _ctx, _ns, name, _data: secrets_applied.append(name),
    )

    lab_deploy.deploy_observability(paths, secrets)

    applied = [args[args.index("-f") + 1] for args in kubectl_args if "apply" in args]
    assert [Path(item).name for item in applied] == [
        "prometheus.yaml",
        "kube-state-metrics.yaml",
        "postgres-exporter.yaml",
        "dashboards.yaml",
    ]
    assert all(Path(item).parent == paths.root / "infra/observability" for item in applied)
    assert ["-n", "monitoring", "rollout", "restart", "deployment/prometheus"] in kubectl_args
    assert rollouts == [
        ("monitoring", "deployment/prometheus"),
        ("monitoring", "deployment/kube-state-metrics"),
        ("monitoring", "deployment/postgres-exporter"),
        ("monitoring", "deployment/grafana"),
    ]
    assert secrets_applied == ["postgres-exporter-auth", "grafana-admin-auth"]
    helm_upgrade = next(cmd for cmd in run_cmds if cmd[:3] == ["helm", "upgrade", "--install"])
    assert helm_upgrade[3] == "grafana"
    assert "grafana/grafana" in helm_upgrade


def _install_observability_fakes(
    monkeypatch: pytest.MonkeyPatch,
    dashboard_uids: list[str],
    *,
    node_ready_value: str = "1",
) -> tuple[list[str], list[str]]:
    queries: list[str] = []
    client_paths: list[str] = []

    def fake_get(
        url: str, params: dict[str, str] | None = None, **_kwargs: object
    ) -> _FakeResponse:
        if url.endswith("/api/v1/query"):
            assert params is not None
            query = params["query"]
            queries.append(query)
            if query == "cnpj_pipeline_mart_estabelecimentos":
                return _FakeResponse(_query_payload("1750"))
            if query == "airflow_dagbag_size":
                return _FakeResponse(_query_payload("4"))
            if "] == 0" in query or query == "pg_up":
                return _FakeResponse(_query_payload("1"))
            if 'kube_node_status_condition{condition="Ready",status="true"}' in query:
                return _FakeResponse(_query_payload(node_ready_value))
            raise AssertionError(f"unexpected PromQL: {query}")
        if url.endswith("/api/v1/alerts"):
            return _FakeResponse(
                {
                    "data": {
                        "alerts": [
                            {"state": "pending", "labels": {"alertname": "OutraAlerta"}},
                            {
                                "state": "firing",
                                "labels": {"alertname": "CnpjMartEstabelecimentosAtivos"},
                            },
                        ]
                    }
                }
            )
        raise AssertionError(f"unexpected Prometheus URL: {url}")

    class _FakeClient:
        def __init__(self, *_args: object, auth: tuple[str, str] | None = None, **_kwargs: object):
            assert auth == ("admin", "s3cr3t-pw")

        def __enter__(self) -> _FakeClient:
            return self

        def __exit__(self, *_exc: object) -> bool:
            return False

        def get(
            self, url: str, params: dict[str, str] | None = None, **_kwargs: object
        ) -> _FakeResponse:
            client_paths.append(url)
            if url.endswith("/api/health"):
                return _FakeResponse({}, status_code=200)
            if url.endswith("/api/datasources/uid/prometheus"):
                return _FakeResponse({"type": "prometheus", "uid": "prometheus"})
            if url.endswith("/api/search"):
                assert params == {"type": "dash-db"}
                return _FakeResponse([{"uid": uid} for uid in dashboard_uids])
            raise AssertionError(f"unexpected Grafana URL: {url}")

    monkeypatch.setattr(lab_smoke.httpx, "get", fake_get)
    monkeypatch.setattr(lab_smoke.httpx, "Client", _FakeClient)
    monkeypatch.setattr(lab_smoke.time, "sleep", lambda _s: None)
    return queries, client_paths


def _write_grafana_password(paths: LabPaths) -> None:
    paths.secrets_dir.mkdir(parents=True, exist_ok=True)
    paths.secrets_dir.chmod(0o700)
    (paths.secrets_dir / "grafana-admin-password").write_text("s3cr3t-pw\n", encoding="utf-8")


def test_smoke_observability_checks_metrics_dashboards_and_alert(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = LabPaths.from_root(tmp_path)
    _write_grafana_password(paths)
    queries, client_paths = _install_observability_fakes(
        monkeypatch, ["cnpj-demo", "airflow-health", "kubernetes-health", "postgres-health"]
    )

    summary = smoke_observability(paths)

    assert set(queries) == {
        "cnpj_pipeline_mart_estabelecimentos",
        "airflow_dagbag_size",
        'sum(kube_node_status_condition{condition="Ready",status="true"})',
        "pg_up",
    }
    assert "/api/health" in " ".join(client_paths)
    assert any(path.endswith("/api/datasources/uid/prometheus") for path in client_paths)
    assert any(path.endswith("/api/search") for path in client_paths)
    assert "cnpj-demo, airflow-health, kubernetes-health, postgres-health" in summary
    assert "pg_up=1.0" in summary
    assert "CnpjMartEstabelecimentosAtivos" in summary
    log_text = paths.alerts_log.read_text(encoding="utf-8")
    assert "CnpjMartEstabelecimentosAtivos" in log_text
    assert "value=1750.0" in log_text
    assert "s3cr3t-pw" not in log_text


def test_smoke_observability_fails_when_kubernetes_health_dashboard_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = LabPaths.from_root(tmp_path)
    _write_grafana_password(paths)
    _install_observability_fakes(monkeypatch, ["cnpj-demo", "airflow-health", "postgres-health"])

    with pytest.raises(LabError, match="kubernetes-health"):
        smoke_observability(paths)
    assert not paths.alerts_log.exists()


def test_smoke_observability_fails_when_postgres_health_dashboard_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = LabPaths.from_root(tmp_path)
    _write_grafana_password(paths)
    _install_observability_fakes(monkeypatch, ["cnpj-demo", "airflow-health", "kubernetes-health"])

    with pytest.raises(LabError, match="postgres-health"):
        smoke_observability(paths)
    assert not paths.alerts_log.exists()


def test_smoke_observability_fails_when_health_metric_stays_zero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = LabPaths.from_root(tmp_path)
    _write_grafana_password(paths)
    _install_observability_fakes(
        monkeypatch,
        ["cnpj-demo", "airflow-health", "kubernetes-health", "postgres-health"],
        node_ready_value="0",
    )
    ticks = iter(range(0, 1000, 10))
    monkeypatch.setattr(lab_smoke.time, "monotonic", lambda: float(next(ticks, 10_000)))

    with pytest.raises(LabError, match="kube_node_status_condition"):
        smoke_observability(paths)


# --- tailnet (tailscale serve) -------------------------------------------------


def test_ports_for_modules_follows_requested_order() -> None:
    assert ports_for_modules(["airflow", "warehouse"]) == [18080, 18081]
    assert ports_for_modules(["warehouse", "observability"]) == [18081, 13000, 19090]


def test_ports_for_modules_rejects_modules_without_ports() -> None:
    with pytest.raises(LabError, match="Nenhum módulo selecionado"):
        ports_for_modules(["fundamentals"])


def test_tailnet_dns_name_strips_trailing_dot(monkeypatch: pytest.MonkeyPatch) -> None:
    payload = json.dumps(
        {"BackendState": "Running", "Self": {"DNSName": "desktop-1.tail2f4647.ts.net."}}
    )
    monkeypatch.setattr(lab_tailnet, "run_cmd", lambda *_a, **_k: _proc(stdout=payload))

    assert tailnet_dns_name() == "desktop-1.tail2f4647.ts.net"


@pytest.mark.parametrize(
    ("payload", "match"),
    [
        ({"BackendState": "NeedsLogin", "Self": {"DNSName": "host.ts.net."}}, "não está conectado"),
        ({"BackendState": "Running", "Self": {}}, "sem DNSName"),
        ({"BackendState": "Running"}, "sem DNSName"),
    ],
)
def test_tailnet_dns_name_rejects_unusable_status(
    payload: dict[str, object], match: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(lab_tailnet, "run_cmd", lambda *_a, **_k: _proc(stdout=json.dumps(payload)))

    with pytest.raises(LabError, match=match):
        tailnet_dns_name()


def test_enable_serve_publishes_each_port_over_https(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[list[str]] = []

    def fake_run_cmd(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        captured.append(list(cmd))
        return _proc(0)

    monkeypatch.setattr(lab_tailnet, "run_cmd", fake_run_cmd)

    enable_serve([18080, 18081])

    assert captured == [
        [
            "tailscale",
            "serve",
            "--bg",
            "--yes",
            "--https=18080",
            "http://127.0.0.1:18080",
        ],
        [
            "tailscale",
            "serve",
            "--bg",
            "--yes",
            "--https=18081",
            "http://127.0.0.1:18081",
        ],
    ]


def test_disable_serve_turns_off_each_port_without_failing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: list[tuple[list[str], bool]] = []

    def fake_run_cmd(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        captured.append((list(cmd), bool(kwargs.get("check", True))))
        return _proc(1, stderr="not served")

    monkeypatch.setattr(lab_tailnet, "run_cmd", fake_run_cmd)

    disable_serve([13000])

    assert captured == [(["tailscale", "serve", "--https=13000", "off"], False)]


def test_tailnet_urls_labels_known_ports() -> None:
    assert tailnet_urls([18080, 13000, 9999], "host.ts.net") == [
        ("Airflow UI / API", "https://host.ts.net:18080"),
        ("Grafana", "https://host.ts.net:13000"),
        ("porta 9999", "https://host.ts.net:9999"),
    ]


def test_ports_for_modules_includes_argo_ui_18443() -> None:
    assert ports_for_modules(["airflow", "argo"]) == [18080, 18443]
    assert tailnet_urls([18443], "host.ts.net") == [("Argo CD UI", "https://host.ts.net:18443")]


def test_local_urls_and_default_ports_include_argocd_ui() -> None:
    assert ("Argo CD UI", "http://127.0.0.1:18443") in LOCAL_URLS
    assert DEFAULT_PORTS == (18080, 18081, 13000, 19090, 18443, 5111)


def test_build_and_push_image_tags_latest_and_pushes_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cmds: list[list[str]] = []

    def fake_run_cmd(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        cmds.append(list(cmd))
        if "rev-parse" in cmd:
            return _proc(0, stdout="abc1234\n")
        if "status" in cmd:
            return _proc(0, stdout="")
        return _proc(0)

    monkeypatch.setattr(lab_cluster, "run_cmd", fake_run_cmd)

    tag = build_and_push_image(tmp_path)

    assert tag == "abc1234"
    build = next(cmd for cmd in cmds if cmd[:2] == ["docker", "build"])
    assert "k3d-cnpj-registry.localhost:5111/cnpj-intel-airflow:abc1234" in build
    assert "localhost:5111/cnpj-intel-airflow:abc1234" in build
    assert "k3d-cnpj-registry.localhost:5111/cnpj-intel-airflow:latest" in build
    assert "localhost:5111/cnpj-intel-airflow:latest" in build
    pushes = [cmd[2] for cmd in cmds if cmd[:2] == ["docker", "push"]]
    assert pushes == [
        "localhost:5111/cnpj-intel-airflow:abc1234",
        "localhost:5111/cnpj-intel-airflow:latest",
    ]


def test_deploy_argo_ensures_secrets_ui_and_root_app(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = LabPaths.from_root(tmp_path)
    secrets = ensure_local_secrets(tmp_path / "secrets")
    namespaces: list[str] = []
    applied_secrets: list[tuple[str, str]] = []
    kubectl_args: list[list[str]] = []
    rollouts: list[tuple[str, str]] = []

    monkeypatch.setattr(
        lab_deploy,
        "_fetch_argocd_manifest",
        lambda _paths: tmp_path / "argocd-install.yaml",
    )
    monkeypatch.setattr(
        lab_deploy,
        "_ensure_namespace",
        lambda _paths, namespace: namespaces.append(namespace),
    )
    monkeypatch.setattr(
        lab_deploy,
        "apply_k8s_secret",
        lambda _kc, _ctx, namespace, name, _data: applied_secrets.append((namespace, name)),
    )
    events: list[tuple[str, object]] = []

    def fake_kubectl(
        _paths: LabPaths, args: list[str], **_kwargs: object
    ) -> subprocess.CompletedProcess[str]:
        kubectl_args.append(list(args))
        events.append(("kubectl", " ".join(args)))
        return _proc(0)

    def fake_rollout(_paths: LabPaths, namespace: str, resource: str, **_kwargs: object) -> None:
        rollouts.append((namespace, resource))
        events.append(("rollout", f"{namespace}/{resource}"))

    monkeypatch.setattr(lab_deploy, "_kubectl", fake_kubectl)
    monkeypatch.setattr(lab_deploy, "_rollout_status", fake_rollout)

    lab_deploy.deploy_argo(paths, secrets)

    assert namespaces == ["data", "airflow", "monitoring", "argocd"]
    assert ("data", "postgres-bootstrap") in applied_secrets
    assert ("data", "whodb-profiles") in applied_secrets
    assert ("airflow", "airflow-metadata") in applied_secrets
    assert ("airflow", "airflow-warehouse-conn") in applied_secrets
    assert ("monitoring", "grafana-admin-auth") in applied_secrets
    assert ("monitoring", "postgres-exporter-auth") in applied_secrets

    applied = [
        args[args.index("-f") + 1] for args in kubectl_args if "apply" in args and "-f" in args
    ]
    assert [Path(item).name for item in applied] == [
        "argocd-install.yaml",
        "argocd-ui.yaml",
        "root-app.yaml",
    ]
    assert not any("demo/namespace.yaml" in item for item in applied)
    ui_apply = next(args for args in kubectl_args if "argocd-ui.yaml" in " ".join(args))
    assert "--server-side" in ui_apply
    assert "--force-conflicts" in ui_apply
    assert ["-n", "argocd", "rollout", "restart", "deployment/argocd-server"] in kubectl_args
    assert any("wait" in args and "--for=condition=Available" in args for args in kubectl_args)
    assert rollouts == [
        ("argocd", "deployment/argocd-server"),
        ("argocd", "statefulset/argocd-application-controller"),
        ("argocd", "deployment/argocd-server"),
    ]

    def idx(kind: str, needle: str) -> int:
        for i, (ev_kind, detail) in enumerate(events):
            if ev_kind == kind and needle in str(detail):
                return i
        raise AssertionError(f"event {kind}:{needle} not found: {events}")

    install_i = idx("kubectl", "argocd-install.yaml")
    wait_i = idx("kubectl", "--for=condition=Available")
    first_rollout_i = idx("rollout", "argocd/deployment/argocd-server")
    controller_i = idx("rollout", "argocd/statefulset/argocd-application-controller")
    ui_i = idx("kubectl", "argocd-ui.yaml")
    restart_i = idx("kubectl", "rollout restart deployment/argocd-server")
    second_rollout_i = max(
        i
        for i, (ev_kind, detail) in enumerate(events)
        if ev_kind == "rollout" and detail == "argocd/deployment/argocd-server"
    )
    root_i = idx("kubectl", "root-app.yaml")

    assert install_i < wait_i < first_rollout_i < controller_i < ui_i < restart_i
    assert restart_i < second_rollout_i < root_i


def test_smoke_argo_checks_health_version_and_applications(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = LabPaths.from_root(tmp_path)
    urls: list[str] = []
    session_payloads: list[object] = []
    encoded = base64.b64encode(b"argo-admin-pw").decode("ascii")
    secret_encoded = encoded
    session_status = 200
    session_body: dict[str, object] = {"token": "jwt-session-token"}

    def fake_get(url: str, **_kwargs: object) -> _FakeResponse:
        urls.append(url)
        if url.endswith("/healthz?full=true"):
            return _FakeResponse({}, status_code=200)
        if url.endswith("/api/version"):
            return _FakeResponse({"Version": "v3.6.4"})
        raise AssertionError(f"unexpected Argo CD URL: {url}")

    def fake_post(url: str, **_kwargs: object) -> _FakeResponse:
        assert url == "http://127.0.0.1:18443/api/v1/session"
        session_payloads.append(_kwargs.get("json"))
        return _FakeResponse(session_body, status_code=session_status)

    monkeypatch.setattr(lab_smoke.httpx, "get", fake_get)
    monkeypatch.setattr(lab_smoke.httpx, "post", fake_post)

    applications = {
        "items": [
            {"metadata": {"name": name}}
            for name in (
                "cnpj-platform",
                "cnpj-warehouse",
                "cnpj-airflow",
                "cnpj-monitoring",
                "cnpj-grafana",
                "cnpj-argo-demo",
            )
        ]
    }
    kubectl_calls: list[list[str]] = []

    def fake_kubectl(
        _paths: LabPaths, args: list[str], **_kwargs: object
    ) -> subprocess.CompletedProcess[str]:
        kubectl_calls.append(list(args))
        if "argocd-initial-admin-secret" in args:
            return _proc(0, stdout=secret_encoded)
        return _proc(0, stdout=json.dumps(applications))

    monkeypatch.setattr(lab_smoke, "_kubectl", fake_kubectl)

    summary = smoke_argo(paths)
    assert "http://127.0.0.1:18443/healthz?full=true" in urls
    assert "http://127.0.0.1:18443/api/version" in urls
    assert session_payloads == [{"username": "admin", "password": "argo-admin-pw"}]
    assert any("argocd-initial-admin-secret" in args for args in kubectl_calls)
    assert "v3.6.4" in summary
    assert "6 Applications" in summary
    assert "argo-admin-pw" not in summary
    assert "jwt-session-token" not in summary

    # falha de autenticação (HTTP não-200)
    session_status = 401
    session_body = {"error": "invalid credentials"}
    with pytest.raises(LabError, match="api/v1/session"):
        smoke_argo(paths)

    # resposta sem token
    session_status = 200
    session_body = {}
    with pytest.raises(LabError, match="token"):
        smoke_argo(paths)
    session_body = {"token": "jwt-session-token"}

    # segredo ausente/vazio ou base64 inválido
    secret_encoded = ""
    with pytest.raises(LabError, match="argocd-initial-admin-secret"):
        smoke_argo(paths)
    secret_encoded = "!!!not-base64!!!"  # noqa: S105 - valor inválido de propósito
    with pytest.raises(LabError, match="base64"):
        smoke_argo(paths)
    secret_encoded = encoded

    # aplicações faltando
    applications["items"] = applications["items"][:-1]
    with pytest.raises(LabError, match="cnpj-argo-demo"):
        smoke_argo(paths)


def test_cnpj_lab_status_show_passwords_reads_argocd_secret(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = LabPaths.from_root(tmp_path)
    monkeypatch.setattr(lab_cli.LabPaths, "from_root", lambda _root=None: paths)
    monkeypatch.setattr(lab_cli, "verify_kubeconfig", lambda _kc: None)
    encoded = base64.b64encode(b"argo-admin-pw").decode("ascii")
    calls: list[list[str]] = []

    def fake_run_cmd(cmd: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        calls.append(list(cmd))
        if "argocd-initial-admin-secret" in cmd:
            return _proc(0, stdout=encoded)
        if "top" in cmd:
            return _proc(1, stderr="metrics unavailable")
        return _proc(0, stdout="ok")

    monkeypatch.setattr(lab_cli, "run_cmd", fake_run_cmd)

    runner = CliRunner()
    shown = runner.invoke(lab_cli.app, ["status", "--show-passwords"])
    assert shown.exit_code == 0
    assert "argo-admin-pw" in shown.stdout
    assert any("argocd-initial-admin-secret" in " ".join(cmd) for cmd in calls)
    assert "Argo CD UI: http://127.0.0.1:18443" in shown.stdout

    hidden = runner.invoke(lab_cli.app, ["status"])
    assert hidden.exit_code == 0
    assert "argo-admin-pw" not in hidden.stdout
    assert "Argo CD UI: http://127.0.0.1:18443" in hidden.stdout
