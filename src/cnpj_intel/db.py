"""PostgreSQL connection, timeout configuration, and raw schema DDL."""

from __future__ import annotations

import os
from typing import Any, LiteralString

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

WAREHOUSE_SCHEMAS: tuple[str, ...] = (
    "raw",
    "staging",
    "intermediate",
    "marts",
    "dbt_test__audit",
)

RAW_TABLE_COLUMNS: dict[str, tuple[str, ...]] = {
    "cnaes": ("codigo", "descricao"),
    "municipios": ("codigo", "descricao"),
    "naturezas": ("codigo", "descricao"),
    "empresas": ("cnpj_basico", "natureza_juridica_codigo", "porte_empresa_codigo"),
    "estabelecimentos": (
        "cnpj_basico",
        "cnpj_ordem",
        "cnpj_dv",
        "identificador_matriz_filial",
        "situacao_cadastral",
        "data_inicio_atividade",
        "cnae_fiscal_principal",
        "uf",
        "municipio_codigo",
    ),
}

_DDL_STATEMENTS: tuple[LiteralString, ...] = (
    """
    CREATE TABLE IF NOT EXISTS raw.cnaes (
        compet_month TEXT NOT NULL,
        source_file TEXT NOT NULL,
        codigo TEXT NOT NULL,
        descricao TEXT NOT NULL,
        loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS raw.municipios (
        compet_month TEXT NOT NULL,
        source_file TEXT NOT NULL,
        codigo TEXT NOT NULL,
        descricao TEXT NOT NULL,
        loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS raw.naturezas (
        compet_month TEXT NOT NULL,
        source_file TEXT NOT NULL,
        codigo TEXT NOT NULL,
        descricao TEXT NOT NULL,
        loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS raw.empresas (
        compet_month TEXT NOT NULL,
        source_file TEXT NOT NULL,
        cnpj_basico TEXT NOT NULL,
        natureza_juridica_codigo TEXT NOT NULL,
        porte_empresa_codigo TEXT NOT NULL,
        loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS raw.estabelecimentos (
        compet_month TEXT NOT NULL,
        source_file TEXT NOT NULL,
        cnpj_basico TEXT NOT NULL,
        cnpj_ordem TEXT NOT NULL,
        cnpj_dv TEXT NOT NULL,
        identificador_matriz_filial TEXT NOT NULL,
        situacao_cadastral TEXT NOT NULL,
        data_inicio_atividade TEXT NOT NULL,
        cnae_fiscal_principal TEXT NOT NULL,
        uf TEXT NOT NULL,
        municipio_codigo TEXT NOT NULL,
        loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS raw.ingestion_runs (
        compet_month TEXT NOT NULL,
        source_file TEXT NOT NULL,
        row_count BIGINT NOT NULL CHECK (row_count > 0),
        archive_sha256 TEXT NOT NULL,
        duration_seconds DOUBLE PRECISION NOT NULL,
        loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        PRIMARY KEY (compet_month, source_file)
    )
    """,
)


def archive_table_name(name: str) -> str:
    """Map an archive filename like ``Empresas0.zip`` to its ``raw`` table name."""
    stem = name.removesuffix(".zip").rstrip("0123456789").lower()
    if stem not in RAW_TABLE_COLUMNS:
        raise ValueError(f"Unsupported archive table mapping for {name!r}")
    return stem


def build_warehouse_dsn(
    url: str | None = None,
    *,
    host: str | None = None,
    port: int | str | None = None,
    user: str | None = None,
    password: str | None = None,
    dbname: str | None = None,
) -> str:
    """Resolve warehouse DSN from ``WAREHOUSE_DATABASE_URL`` or ``WAREHOUSE_PG_*`` env vars."""
    explicit_url = url or os.environ.get("WAREHOUSE_DATABASE_URL")
    if explicit_url:
        return explicit_url

    pg_host = host or os.environ.get("WAREHOUSE_PG_HOST")
    pg_port = str(port if port is not None else os.environ.get("WAREHOUSE_PG_PORT", "5432"))
    pg_user = user or os.environ.get("WAREHOUSE_PG_USER")
    pg_password = password if password is not None else os.environ.get("WAREHOUSE_PG_PASSWORD")
    pg_db = dbname or os.environ.get("WAREHOUSE_PG_DB")

    missing = [
        env_name
        for env_name, val in (
            ("WAREHOUSE_PG_HOST", pg_host),
            ("WAREHOUSE_PG_USER", pg_user),
            ("WAREHOUSE_PG_PASSWORD", pg_password),
            ("WAREHOUSE_PG_DB", pg_db),
        )
        if not val
    ]
    if missing:
        raise ValueError(
            "Warehouse database connection is not configured; set WAREHOUSE_DATABASE_URL "
            f"or discrete env vars ({', '.join(missing)})"
        )

    return make_conninfo(
        host=pg_host,
        port=pg_port,
        user=pg_user,
        password=pg_password,
        dbname=pg_db,
    )


def open_connection(
    dsn: str,
    statement_timeout_ms: int | None = None,
    idle_tx_timeout_ms: int | None = None,
) -> psycopg.Connection:
    """Open a non-autocommit psycopg connection with bounded statement and idle-tx timeouts."""
    if statement_timeout_ms is None:
        statement_timeout_ms = int(os.getenv("WAREHOUSE_STATEMENT_TIMEOUT_MS", "120000"))
    if idle_tx_timeout_ms is None:
        idle_tx_timeout_ms = int(os.getenv("WAREHOUSE_IDLE_TX_TIMEOUT_MS", "60000"))
    if statement_timeout_ms <= 0:
        raise ValueError("statement_timeout_ms must be positive")
    if idle_tx_timeout_ms <= 0:
        raise ValueError("idle_tx_timeout_ms must be positive")
    options = (
        f"-c statement_timeout={statement_timeout_ms} "
        f"-c idle_in_transaction_session_timeout={idle_tx_timeout_ms}"
    )
    return psycopg.connect(dsn, autocommit=False, options=options)


def ensure_raw_schema(conn: psycopg.Connection) -> None:
    """Create warehouse schemas, raw landing tables, ingestion log, and partition indexes."""
    with conn.transaction(), conn.cursor() as cur:
        # Serialize concurrent DDL across parallel Dynamic Task Mapping pods.
        cur.execute("SELECT pg_advisory_xact_lock(5861001)")
        for schema_name in WAREHOUSE_SCHEMAS:
            cur.execute(
                sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema_name))
            )
        for stmt in _DDL_STATEMENTS:
            cur.execute(stmt)
        for table_name in RAW_TABLE_COLUMNS:
            index_name = f"idx_raw_{table_name}_month_file"
            cur.execute(
                sql.SQL(
                    "CREATE INDEX IF NOT EXISTS {} ON {}.{} (compet_month, source_file)"
                ).format(
                    sql.Identifier(index_name),
                    sql.Identifier("raw"),
                    sql.Identifier(table_name),
                )
            )


def fetch_ingestion_status(
    conn: psycopg.Connection, month: str | None = None
) -> list[dict[str, Any]]:
    """Return recorded runs from ``raw.ingestion_runs`` ordered by competence and source file."""
    with conn.cursor() as cur:
        if month is None:
            cur.execute(
                """
                SELECT compet_month, source_file, row_count, archive_sha256,
                       duration_seconds, loaded_at
                FROM raw.ingestion_runs
                ORDER BY compet_month DESC, source_file ASC
                """
            )
        else:
            cur.execute(
                """
                SELECT compet_month, source_file, row_count, archive_sha256,
                       duration_seconds, loaded_at
                FROM raw.ingestion_runs
                WHERE compet_month = %s
                ORDER BY source_file ASC
                """,
                (month,),
            )
        rows = cur.fetchall()

    return [
        {
            "month": row[0],
            "file": row[1],
            "rows": int(row[2]),
            "sha256": row[3],
            "seconds": float(row[4]),
            "loaded_at": row[5].isoformat(),
        }
        for row in rows
    ]
