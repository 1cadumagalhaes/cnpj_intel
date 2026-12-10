"""Typer CLI for Receita Federal CNPJ discovery, demo seeding, and PostgreSQL ingestion."""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Annotated

import typer

from cnpj_intel.db import build_warehouse_dsn, fetch_ingestion_status, open_connection
from cnpj_intel.ingest import load_archive
from cnpj_intel.sources import ArchiveMode, discover_archives, seed_demo_archives, validate_month

logger = logging.getLogger("cnpj_intel.cli")

app = typer.Typer(
    name="cnpj-intel",
    help="Pipeline Receita Federal CNPJ -> PostgreSQL.",
    no_args_is_help=True,
)


def _configure_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")


@app.command("seed-demo")
def seed_demo(
    root: Annotated[
        Path,
        typer.Option("--root", help="Diretório base de dados brutos."),
    ] = Path(".local/cnpj-data/demo"),
    month: Annotated[
        str,
        typer.Option("--month", help="Competência YYYY-MM."),
    ] = "2026-11",
    force: Annotated[
        bool,
        typer.Option("--force", help="Regerar arquivos ZIP de demonstração existentes."),
    ] = False,
) -> None:
    """Gerar os 9 ZIPs determinísticos de demonstração no formato da Receita Federal."""
    _configure_logging()
    validate_month(month)
    names = seed_demo_archives(root, month, force=force)
    typer.echo(f"Seeded {len(names)} demo archives under {root / 'raw' / month}")
    for name in names:
        typer.echo(name)


@app.command("discover")
def discover(
    root: Annotated[
        Path,
        typer.Option("--root", help="Diretório base de dados brutos."),
    ] = Path(".local/cnpj-data/demo"),
    month: Annotated[
        str,
        typer.Option("--month", help="Competência YYYY-MM."),
    ] = "2026-11",
    mode: Annotated[
        ArchiveMode,
        typer.Option("--mode", help="Origem dos dados: demo ou receita."),
    ] = "demo",
    offline: Annotated[
        bool,
        typer.Option("--offline", help="Usar apenas cache local em raw/<month>."),
    ] = False,
) -> None:
    """Listar arquivos ZIP disponíveis para a competência informada."""
    _configure_logging()
    names = discover_archives(root, month, mode=mode, offline=offline)
    for name in names:
        typer.echo(name)


@app.command("load")
def load(
    root: Annotated[
        Path,
        typer.Option("--root", help="Diretório base de dados brutos."),
    ] = Path(".local/cnpj-data/demo"),
    month: Annotated[
        str,
        typer.Option("--month", help="Competência YYYY-MM."),
    ] = "2026-11",
    mode: Annotated[
        ArchiveMode,
        typer.Option("--mode", help="Origem dos dados: demo ou receita."),
    ] = "demo",
    files: Annotated[
        list[str] | None,
        typer.Option("--file", help="Arquivo específico a ingerir (repetível)."),
    ] = None,
    offline: Annotated[
        bool,
        typer.Option("--offline", help="Usar apenas cache local em raw/<month>."),
    ] = False,
    dsn: Annotated[
        str | None,
        typer.Option("--dsn", help="DSN PostgreSQL (padrão: WAREHOUSE_DATABASE_URL / PG_*)."),
    ] = None,
) -> None:
    """Ingerir um ou todos os arquivos CNPJ da competência para o schema raw do PostgreSQL."""
    _configure_logging()
    validate_month(month)
    resolved_dsn = build_warehouse_dsn(dsn)
    selected = files or discover_archives(root, month, mode=mode, offline=offline)
    for name in selected:
        result = load_archive(
            resolved_dsn,
            root,
            month,
            name,
            mode=mode,
            offline=offline,
        )
        logger.info(
            "loaded file=%s month=%s table=%s rows=%s seconds=%s",
            result["file"],
            result["month"],
            result["table"],
            result["rows"],
            result["seconds"],
        )
        typer.echo(
            f"{result['file']}: table=raw.{result['table']} rows={result['rows']} "
            f"seconds={result['seconds']}"
        )


@app.command("status")
def status(
    month: Annotated[
        str | None,
        typer.Option("--month", help="Filtrar por competência YYYY-MM."),
    ] = None,
    dsn: Annotated[
        str | None,
        typer.Option("--dsn", help="DSN PostgreSQL (padrão: WAREHOUSE_DATABASE_URL / PG_*)."),
    ] = None,
) -> None:
    """Exibir execuções registradas em raw.ingestion_runs."""
    _configure_logging()
    if month is not None:
        validate_month(month)
    resolved_dsn = build_warehouse_dsn(dsn)
    with open_connection(resolved_dsn) as conn:
        runs = fetch_ingestion_status(conn, month=month)
    if not runs:
        typer.echo("No ingestion runs recorded.")
        return
    for run in runs:
        typer.echo(
            f"{run['month']} {run['file']}: rows={run['rows']} "
            f"seconds={run['seconds']} sha256={str(run['sha256'])[:12]}"
        )


if __name__ == "__main__":
    app()
