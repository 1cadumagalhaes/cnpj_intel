"""CNPJ data pipeline package for PostgreSQL ingestion and Kubernetes orchestration."""

from __future__ import annotations

from cnpj_intel.db import build_warehouse_dsn, ensure_raw_schema, open_connection
from cnpj_intel.ingest import CsvParseError, iter_archive_rows, load_archive
from cnpj_intel.sources import (
    BASE_URL,
    COMPANIES,
    DEMO_ARCHIVES,
    ESTABS,
    KNOWN,
    REFS,
    SCHEMAS,
    discover_archives,
    fetch_archive,
    month_end,
    seed_demo_archives,
    validate_month,
    validate_name,
)

__all__ = [
    "BASE_URL",
    "COMPANIES",
    "CsvParseError",
    "DEMO_ARCHIVES",
    "ESTABS",
    "KNOWN",
    "REFS",
    "SCHEMAS",
    "build_warehouse_dsn",
    "discover_archives",
    "ensure_raw_schema",
    "fetch_archive",
    "iter_archive_rows",
    "load_archive",
    "month_end",
    "open_connection",
    "seed_demo_archives",
    "validate_month",
    "validate_name",
]
