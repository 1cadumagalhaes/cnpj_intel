"""Unit tests for cnpj_intel.ingest, cnpj_intel.db, and cnpj_intel.k8s."""

from __future__ import annotations

import io
import zipfile
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast

import pytest
from cosmos import ExecutionConfig, ExecutionMode

from cnpj_intel import db, ingest
from cnpj_intel.db import build_warehouse_dsn, ensure_raw_schema, open_connection
from cnpj_intel.ingest import CsvParseError, _CrcVerifiedStream, iter_archive_rows, load_archive
from cnpj_intel.k8s import LIGHT, MEDIUM, dbt_executor_config
from cnpj_intel.sources import seed_demo_archives


def _write_raw_zip(path: Path, members: dict[str, bytes], *, stored: bool = False) -> None:
    compression = zipfile.ZIP_STORED if stored else zipfile.ZIP_DEFLATED
    with zipfile.ZipFile(path, "w", compression=compression) as archive:
        for member_name, data in members.items():
            archive.writestr(member_name, data)


def test_iter_archive_rows_demo_counts_and_leading_zeros(tmp_path: Path) -> None:
    seed_demo_archives(tmp_path, "2026-11")
    folder = tmp_path / "raw" / "2026-11"

    estab_rows = [
        row
        for i in range(4)
        for row in iter_archive_rows(
            folder / f"Estabelecimentos{i}.zip", f"Estabelecimentos{i}.zip"
        )
    ]
    emp_rows = [
        row
        for i in range(2)
        for row in iter_archive_rows(folder / f"Empresas{i}.zip", f"Empresas{i}.zip")
    ]
    cnae_rows = list(iter_archive_rows(folder / "Cnaes.zip", "Cnaes.zip"))
    muni_rows = list(iter_archive_rows(folder / "Municipios.zip", "Municipios.zip"))
    nat_rows = list(iter_archive_rows(folder / "Naturezas.zip", "Naturezas.zip"))

    assert len(estab_rows) == 2000
    assert len(emp_rows) == 1002
    assert len(cnae_rows) == 25
    assert len(muni_rows) == 22
    assert len(nat_rows) == 10

    assert estab_rows[0][0] == "00000001"
    assert estab_rows[0][1] == "0001"
    assert emp_rows[0][0] == "00000001"
    assert cnae_rows[0][0] == "0111301"
    assert muni_rows[0][0] == "0001"
    assert nat_rows[0][0] == "0000"


def test_iter_archive_rows_rejects_bad_zip_and_unsafe_members(tmp_path: Path) -> None:
    bad_zip = tmp_path / "Cnaes.zip"
    bad_zip.write_bytes(b"not a zip archive")
    with pytest.raises(ValueError, match="Invalid ZIP archive"):
        list(iter_archive_rows(bad_zip, "Cnaes.zip"))

    multi_zip = tmp_path / "multi.zip"
    _write_raw_zip(multi_zip, {"a.csv": b"01;A\n", "b.csv": b"02;B\n"})
    with pytest.raises(ValueError, match="exactly one safe file"):
        list(iter_archive_rows(multi_zip, "Cnaes.zip"))

    slip_zip = tmp_path / "slip.zip"
    _write_raw_zip(slip_zip, {"../evil.csv": b"01;A\n"})
    with pytest.raises(ValueError, match="exactly one safe file"):
        list(iter_archive_rows(slip_zip, "Cnaes.zip"))


def test_iter_archive_rows_rejects_crc_mismatch(tmp_path: Path) -> None:
    corrupt_zip = tmp_path / "corrupt.zip"
    _write_raw_zip(corrupt_zip, {"Cnaes.csv": b"0111301;Cultivo de arroz\n"}, stored=True)
    raw = bytearray(corrupt_zip.read_bytes())
    idx = raw.index(b"Cultivo")
    raw[idx] ^= 0xFF
    corrupt_zip.write_bytes(bytes(raw))

    with pytest.raises((zipfile.BadZipFile, ValueError), match="CRC"):
        list(iter_archive_rows(corrupt_zip, "Cnaes.zip"))

    # Also exercise _CrcVerifiedStream directly for size/CRC enforcement.
    verified = _CrcVerifiedStream(io.BytesIO(b"abc"), expected_size=3, expected_crc=0, name="test")
    assert verified.read(10) == b"abc"
    with pytest.raises(ValueError, match="failed size/CRC validation"):
        verified.read(10)


def test_iter_archive_rows_csv_parse_error_omits_pii(tmp_path: Path) -> None:
    bad_csv_zip = tmp_path / "Estabelecimentos1.zip"
    _write_raw_zip(bad_csv_zip, {"dados.csv": b"01234567;0001;PII_SECRETO_VAZADO\n"})

    with pytest.raises(CsvParseError) as exc_info:
        list(iter_archive_rows(bad_csv_zip, "Estabelecimentos1.zip"))

    msg = str(exc_info.value)
    assert "line 1" in msg
    assert "expected 30, got 3" in msg
    assert "PII_SECRETO_VAZADO" not in msg
    assert "SECRETO" not in msg
    assert "dados.csv" not in msg


class _FakeCopy:
    def __init__(self, sink: list[tuple[Any, ...]]) -> None:
        self._sink = sink

    def __enter__(self) -> _FakeCopy:
        return self

    def __exit__(self, *args: object) -> bool:
        return False

    def write_row(self, row: tuple[Any, ...]) -> None:
        self._sink.append(row)


class _FakeCursor:
    def __init__(self, conn: _FakeConnection) -> None:
        self._conn = conn

    def __enter__(self) -> _FakeCursor:
        return self

    def __exit__(self, *args: object) -> bool:
        return False

    def execute(self, query: Any, params: Any = None) -> None:
        rendered = query.as_string(None) if hasattr(query, "as_string") else str(query)
        self._conn.executed.append((rendered, params))

    def copy(self, stmt: Any) -> _FakeCopy:
        rendered = stmt.as_string(None) if hasattr(stmt, "as_string") else str(stmt)
        self._conn.copy_statements.append(rendered)
        return _FakeCopy(self._conn.copied_rows)


class _FakeConnection:
    def __init__(self) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.copy_statements: list[str] = []
        self.copied_rows: list[tuple[Any, ...]] = []
        self.tx_depth = 0
        self.closed = False

    def __enter__(self) -> _FakeConnection:
        return self

    def __exit__(self, *args: object) -> bool:
        self.closed = True
        return False

    @contextmanager
    def transaction(self) -> Any:
        self.tx_depth += 1
        try:
            yield self
        finally:
            self.tx_depth -= 1

    def cursor(self) -> _FakeCursor:
        return _FakeCursor(self)


def test_load_archive_with_mocked_psycopg(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake_conn = _FakeConnection()
    monkeypatch.setattr(ingest, "open_connection", lambda _dsn: fake_conn)

    result = load_archive("postgresql://mock/warehouse", tmp_path, "2026-11", "Cnaes.zip")

    sql_texts = [sql_str for sql_str, _ in fake_conn.executed]
    assert any("pg_advisory_xact_lock(5861001)" in s for s in sql_texts)
    assert any('CREATE TEMP TABLE "_stage_cnaes"' in s for s in sql_texts)
    assert any('DELETE FROM "raw"."cnaes"' in s for s in sql_texts)
    assert any('INSERT INTO "raw"."cnaes"' in s for s in sql_texts)
    assert any("INSERT INTO raw.ingestion_runs" in s for s in sql_texts)
    assert any("ON CONFLICT (compet_month, source_file) DO UPDATE" in s for s in sql_texts)

    assert len(fake_conn.copy_statements) == 1
    assert 'COPY "_stage_cnaes" ("codigo", "descricao") FROM STDIN' in fake_conn.copy_statements[0]
    assert len(fake_conn.copied_rows) == 25

    assert result["file"] == "Cnaes.zip"
    assert result["month"] == "2026-11"
    assert result["mode"] == "demo"
    assert result["table"] == "cnaes"
    assert result["rows"] == 25
    assert isinstance(result["sha256"], str)
    assert len(result["sha256"]) == 64
    assert isinstance(result["seconds"], float)


def test_load_archive_rejects_empty_archive(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "raw" / "2026-11"
    folder.mkdir(parents=True)
    _write_raw_zip(folder / "Cnaes.zip", {"Cnaes.csv": b""})

    fake_conn = _FakeConnection()
    monkeypatch.setattr(ingest, "open_connection", lambda _dsn: fake_conn)

    with pytest.raises(ValueError, match="produced 0 rows"):
        load_archive("postgresql://mock/warehouse", tmp_path, "2026-11", "Cnaes.zip")

    sql_texts = [sql_str for sql_str, _ in fake_conn.executed]
    assert not any("DELETE FROM" in s for s in sql_texts)


def test_ensure_raw_schema_acquires_advisory_lock_and_creates_objects() -> None:
    fake_conn = _FakeConnection()
    ensure_raw_schema(cast(Any, fake_conn))
    sql_texts = [sql_str for sql_str, _ in fake_conn.executed]
    assert sql_texts[0] == "SELECT pg_advisory_xact_lock(5861001)"
    assert any('CREATE SCHEMA IF NOT EXISTS "raw"' in s for s in sql_texts)
    assert any(
        'CREATE INDEX IF NOT EXISTS "idx_raw_estabelecimentos_month_file"' in s for s in sql_texts
    )


def test_build_warehouse_dsn_variants(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in (
        "WAREHOUSE_DATABASE_URL",
        "WAREHOUSE_PG_HOST",
        "WAREHOUSE_PG_PORT",
        "WAREHOUSE_PG_USER",
        "WAREHOUSE_PG_PASSWORD",
        "WAREHOUSE_PG_DB",
    ):
        monkeypatch.delenv(var, raising=False)

    assert build_warehouse_dsn("postgresql://u:p@host:5432/db") == "postgresql://u:p@host:5432/db"

    monkeypatch.setenv("WAREHOUSE_DATABASE_URL", "postgresql://env:secret@pg:5432/wh")
    assert build_warehouse_dsn() == "postgresql://env:secret@pg:5432/wh"

    monkeypatch.delenv("WAREHOUSE_DATABASE_URL")
    monkeypatch.setenv("WAREHOUSE_PG_HOST", "postgres.data.svc")
    monkeypatch.setenv("WAREHOUSE_PG_PORT", "5433")
    monkeypatch.setenv("WAREHOUSE_PG_USER", "warehouse")
    monkeypatch.setenv("WAREHOUSE_PG_PASSWORD", "test-pass")
    monkeypatch.setenv("WAREHOUSE_PG_DB", "warehouse")
    dsn = build_warehouse_dsn()
    assert "host=postgres.data.svc" in dsn
    assert "port=5433" in dsn
    assert "dbname=warehouse" in dsn

    monkeypatch.delenv("WAREHOUSE_PG_DB")
    with pytest.raises(ValueError, match="WAREHOUSE_PG_DB"):
        build_warehouse_dsn()


def test_open_connection_validates_timeouts(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValueError, match="statement_timeout_ms"):
        open_connection("postgresql://u:p@localhost/db", statement_timeout_ms=0)
    with pytest.raises(ValueError, match="idle_tx_timeout_ms"):
        open_connection("postgresql://u:p@localhost/db", idle_tx_timeout_ms=-5)

    captured: dict[str, Any] = {}

    def fake_connect(dsn: str, **kwargs: Any) -> str:
        captured["dsn"] = dsn
        captured["kwargs"] = kwargs
        return "conn"

    monkeypatch.setattr(db.psycopg, "connect", fake_connect)
    assert open_connection("postgresql://u:p@localhost/db", 5000, 3000) == "conn"
    assert captured["kwargs"]["autocommit"] is False
    assert (
        "-c statement_timeout=5000 -c idle_in_transaction_session_timeout=3000"
        in captured["kwargs"]["options"]
    )


def test_open_connection_reads_timeouts_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("WAREHOUSE_STATEMENT_TIMEOUT_MS", raising=False)
    monkeypatch.delenv("WAREHOUSE_IDLE_TX_TIMEOUT_MS", raising=False)

    captured: list[str] = []

    def fake_connect(_dsn: str, **kwargs: Any) -> str:
        captured.append(kwargs["options"])
        return "conn"

    monkeypatch.setattr(db.psycopg, "connect", fake_connect)

    assert open_connection("postgresql://u:p@localhost/db") == "conn"
    assert (
        captured[-1] == "-c statement_timeout=120000 -c idle_in_transaction_session_timeout=60000"
    )

    monkeypatch.setenv("WAREHOUSE_STATEMENT_TIMEOUT_MS", "240000")
    monkeypatch.setenv("WAREHOUSE_IDLE_TX_TIMEOUT_MS", "90000")
    assert open_connection("postgresql://u:p@localhost/db") == "conn"
    assert (
        captured[-1] == "-c statement_timeout=240000 -c idle_in_transaction_session_timeout=90000"
    )

    monkeypatch.setenv("WAREHOUSE_STATEMENT_TIMEOUT_MS", "0")
    with pytest.raises(ValueError, match="statement_timeout_ms"):
        open_connection("postgresql://u:p@localhost/db")

    monkeypatch.setenv("WAREHOUSE_STATEMENT_TIMEOUT_MS", "120000")
    monkeypatch.setenv("WAREHOUSE_IDLE_TX_TIMEOUT_MS", "-10")
    with pytest.raises(ValueError, match="idle_tx_timeout_ms"):
        open_connection("postgresql://u:p@localhost/db")


def test_iter_archive_rows_strips_nul_bytes_preserving_crc(tmp_path: Path) -> None:
    zip_path = tmp_path / "Cnaes.zip"
    payload = b"0111301;Cultivo\x00 de arroz\n0111302;Cultivo de \x00milho\x00\n"
    _write_raw_zip(zip_path, {"Cnaes.csv": payload}, stored=True)

    rows = list(iter_archive_rows(zip_path, "Cnaes.zip"))
    assert rows == [
        ("0111301", "Cultivo de arroz"),
        ("0111302", "Cultivo de milho"),
    ]
    assert all("\x00" not in cell for row in rows for cell in row)

    corrupt_zip = tmp_path / "Cnaes_corrupt.zip"
    _write_raw_zip(corrupt_zip, {"Cnaes.csv": payload}, stored=True)
    raw = bytearray(corrupt_zip.read_bytes())
    idx = raw.index(b"arroz")
    raw[idx] ^= 0xFF
    corrupt_zip.write_bytes(bytes(raw))
    with pytest.raises((zipfile.BadZipFile, ValueError), match="CRC"):
        list(iter_archive_rows(corrupt_zip, "Cnaes.zip"))


def test_dbt_executor_config_selects_light_for_watcher_and_medium_otherwise() -> None:
    assert dbt_executor_config(ExecutionConfig(execution_mode=ExecutionMode.WATCHER)) is LIGHT
    assert dbt_executor_config(ExecutionConfig(execution_mode=ExecutionMode.LOCAL)) is MEDIUM
    assert dbt_executor_config(ExecutionConfig(execution_mode=ExecutionMode.KUBERNETES)) is MEDIUM
