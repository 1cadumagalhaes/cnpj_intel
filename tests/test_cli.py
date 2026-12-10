"""Typer CLI tests for cnpj-intel."""

from __future__ import annotations

from pathlib import Path

from typer.testing import CliRunner

from cnpj_intel import cli as intel_cli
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
