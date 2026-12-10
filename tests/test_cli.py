"""Typer CLI tests for cnpj-intel and cnpj-lab (Aula 4)."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from typer.testing import CliRunner

from cnpj_intel import cli as intel_cli
from cnpj_intel.lab import cli as lab_cli
from cnpj_intel.lab.config import LabPaths
from cnpj_intel.lab.preflight import CheckResult
from cnpj_intel.sources import DEMO_ARCHIVES

runner = CliRunner()
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
# TERM must not be "dumb": rich then locks the layout to 80 columns and elides
# option names ("--reprocess-beha…"), breaking the substring assertions below.
_HELP_ENV = {"COLUMNS": "200", "NO_COLOR": "1", "TERM": "xterm-256color"}


def _plain(text: str) -> str:
    return _ANSI_RE.sub("", text)


def test_cnpj_intel_help() -> None:
    result = runner.invoke(intel_cli.app, ["--help"], env=_HELP_ENV)
    assert result.exit_code == 0
    for cmd in ("seed-demo", "discover", "load", "status"):
        assert cmd in _plain(result.stdout)


def test_cnpj_intel_seed_demo_and_discover(tmp_path: Path) -> None:
    seed_res = runner.invoke(
        intel_cli.app,
        ["seed-demo", "--root", str(tmp_path), "--month", "2026-11"],
    )
    assert seed_res.exit_code == 0
    assert "Seeded 9 demo archives" in seed_res.stdout
    for name in DEMO_ARCHIVES:
        assert (tmp_path / "raw" / "2026-11" / name).is_file()

    disc_res = runner.invoke(
        intel_cli.app,
        ["discover", "--root", str(tmp_path), "--month", "2026-11", "--offline"],
    )
    assert disc_res.exit_code == 0
    assert disc_res.stdout.strip().splitlines() == sorted(DEMO_ARCHIVES)


def test_cnpj_intel_discover_rejects_invalid_month(tmp_path: Path) -> None:
    result = runner.invoke(
        intel_cli.app,
        ["discover", "--root", str(tmp_path), "--month", "2026-13"],
    )
    assert result.exit_code != 0
    assert isinstance(result.exception, ValueError)


def test_cnpj_lab_help() -> None:
    result = runner.invoke(lab_cli.app, ["--help"], env=_HELP_ENV)
    assert result.exit_code == 0
    for cmd in (
        "preflight",
        "up",
        "down",
        "build-image",
        "sync-dags",
        "smoke",
        "backfill",
        "status",
    ):
        assert cmd in _plain(result.stdout)


def test_cnpj_lab_backfill_help_and_dry_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    help_res = runner.invoke(lab_cli.app, ["backfill", "--help"], env=_HELP_ENV)
    assert help_res.exit_code == 0
    for opt in (
        "--dag-id",
        "--from-date",
        "--to-date",
        "--reprocess-behavior",
        "--max-active-runs",
        "--mode",
        "--run-on-latest-version",
        "--dry-run",
        "--wait",
    ):
        assert opt in _plain(help_res.stdout)

    fake_paths = LabPaths.from_root(tmp_path)
    monkeypatch.setattr(lab_cli.LabPaths, "from_root", lambda _root=None: fake_paths)
    verified: list[Path] = []
    monkeypatch.setattr(lab_cli, "verify_kubeconfig", lambda kc: verified.append(kc))

    captured_kwargs: list[dict[str, object]] = []

    def fake_run_native_backfill(paths: LabPaths, **kwargs: object) -> str:
        assert paths == fake_paths
        captured_kwargs.append(kwargs)
        return "backfill (cnpj_pipeline 2026-09-01..2026-10-01, dry-run): ok"

    monkeypatch.setattr(lab_cli, "run_native_backfill", fake_run_native_backfill)

    res = runner.invoke(lab_cli.app, ["backfill", "--dry-run"])
    assert res.exit_code == 0
    assert verified == [fake_paths.kubeconfig]
    assert captured_kwargs == [
        {
            "dag_id": "cnpj_pipeline",
            "from_date": "2026-09-01",
            "to_date": "2026-10-01",
            "reprocess_behavior": "none",
            "max_active_runs": 1,
            "mode": "demo",
            "run_on_latest_version": None,
            "dry_run": True,
            "wait": True,
        }
    ]
    assert "dry-run" in res.stdout

    no_latest_res = runner.invoke(
        lab_cli.app, ["backfill", "--no-run-on-latest-version", "--dry-run"]
    )
    assert no_latest_res.exit_code == 0
    assert captured_kwargs[-1]["run_on_latest_version"] is False


def test_cnpj_lab_preflight_json_ok_and_fail(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_paths = LabPaths.from_root(tmp_path)
    monkeypatch.setattr(lab_cli.LabPaths, "from_root", lambda _root=None: fake_paths)

    monkeypatch.setattr(
        lab_cli,
        "run_preflight",
        lambda _root: [
            CheckResult(name="repo_filesystem", status="ok", detail="ext4"),
            CheckResult(name="bin:dbt", status="warn", detail="optional missing"),
        ],
    )
    ok_res = runner.invoke(lab_cli.app, ["preflight", "--json"])
    assert ok_res.exit_code == 0
    payload = json.loads(ok_res.stdout)
    assert payload["ok"] is True
    assert len(payload["checks"]) == 2

    monkeypatch.setattr(
        lab_cli,
        "run_preflight",
        lambda _root: [
            CheckResult(name="docker_daemon", status="fail", detail="daemon unreachable"),
        ],
    )
    fail_res = runner.invoke(lab_cli.app, ["preflight", "--json"])
    assert fail_res.exit_code == 1
    fail_payload = json.loads(fail_res.stdout)
    assert fail_payload["ok"] is False
    assert fail_payload["checks"][0]["status"] == "fail"
