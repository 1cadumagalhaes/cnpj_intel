"""Typer CLI tests for cnpj-intel and cnpj-lab (Aula 2)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from cnpj_intel import cli as intel_cli
from cnpj_intel.lab import cli as lab_cli
from cnpj_intel.lab.config import LabPaths
from cnpj_intel.lab.preflight import CheckResult
from cnpj_intel.sources import DEMO_ARCHIVES

runner = CliRunner()


def test_cnpj_intel_help() -> None:
    result = runner.invoke(intel_cli.app, ["--help"])
    assert result.exit_code == 0
    for cmd in ("seed-demo", "discover", "load", "status"):
        assert cmd in result.stdout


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
    result = runner.invoke(lab_cli.app, ["--help"])
    assert result.exit_code == 0
    for cmd in ("preflight", "up", "down", "smoke", "status"):
        assert cmd in result.stdout
    for future_cmd in ("build-image", "sync-dags", "backfill"):
        assert future_cmd not in result.stdout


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
