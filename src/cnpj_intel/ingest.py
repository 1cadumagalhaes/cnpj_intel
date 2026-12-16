"""Streaming ZIP validation, PII-free CSV projection, and PostgreSQL COPY ingestion."""

from __future__ import annotations

import csv
import hashlib
import io
import time
import zipfile
import zlib
from collections.abc import Iterator
from pathlib import Path
from typing import IO, TYPE_CHECKING

from psycopg import sql

from cnpj_intel.db import (
    RAW_TABLE_COLUMNS,
    archive_table_name,
    ensure_raw_schema,
    open_connection,
)
from cnpj_intel.sources import (
    KNOWN,
    SCHEMAS,
    ArchiveMode,
    fetch_archive,
    validate_month,
    validate_name,
)

if TYPE_CHECKING:
    from _typeshed import WriteableBuffer

_CHUNK_SIZE = 1024 * 1024


class CsvParseError(ValueError):
    """Raised when an archive CSV row violates column count or encoding without quoting PII."""


class _CrcVerifiedStream(io.RawIOBase):
    """Wrap a ZipExtFile stream to verify uncompressed size and CRC-32 at EOF."""

    def __init__(self, source: IO[bytes], expected_size: int, expected_crc: int, name: str) -> None:
        self._source = source
        self._expected_size = expected_size
        self._expected_crc = expected_crc
        self._name = name
        self._size = 0
        self._crc = 0
        self._verified = False

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: WriteableBuffer) -> int:
        mv = memoryview(buffer)
        chunk = self._source.read(len(mv))
        if not chunk:
            if not self._verified:
                self._verified = True
                if self._size != self._expected_size or self._crc != self._expected_crc:
                    raise ValueError(f"ZIP member failed size/CRC validation: {self._name}")
            return 0
        n = len(chunk)
        mv[:n] = chunk
        self._size += n
        self._crc = zlib.crc32(chunk, self._crc)
        return n


def _open_single_member(zip_path: Path) -> tuple[zipfile.ZipFile, zipfile.ZipInfo]:
    try:
        archive = zipfile.ZipFile(zip_path)
    except zipfile.BadZipFile:
        raise ValueError(f"Invalid ZIP archive: {zip_path.name}") from None

    members = [member for member in archive.infolist() if not member.is_dir()]
    if len(members) != 1:
        archive.close()
        raise ValueError(f"ZIP must have exactly one safe file: {zip_path.name}")

    member_path = Path(members[0].filename)
    if member_path.is_absolute() or ".." in member_path.parts:
        archive.close()
        raise ValueError(f"ZIP must have exactly one safe file: {zip_path.name}")

    return archive, members[0]


def _projection_indices(name: str) -> tuple[int, ...]:
    table_name = archive_table_name(name)
    full_schema = SCHEMAS[name]
    target_columns = RAW_TABLE_COLUMNS[table_name]
    return tuple(full_schema.index(col) for col in target_columns)


def iter_archive_rows(zip_path: Path, name: str) -> Iterator[tuple[str, ...]]:
    """Stream validated, non-PII projected rows directly from a Receita ZIP archive."""
    validate_name(name)
    expected_cols = KNOWN[name]
    indices = _projection_indices(name)

    archive, info = _open_single_member(zip_path)
    try:
        with archive.open(info) as raw_member:
            verified = _CrcVerifiedStream(
                raw_member,
                expected_size=info.file_size,
                expected_crc=info.CRC,
                name=name,
            )
            buffered = io.BufferedReader(verified, buffer_size=_CHUNK_SIZE)
            text_stream = io.TextIOWrapper(buffered, encoding="latin-1", newline="")
            reader = csv.reader(
                (line.replace("\x00", "") for line in text_stream),
                delimiter=";",
                quotechar='"',
                doublequote=True,
                strict=True,
            )
            line_no = 0
            try:
                for row in reader:
                    line_no += 1
                    if len(row) != expected_cols:
                        raise CsvParseError(
                            f"Invalid CSV column count in {name} at line {line_no}: "
                            f"expected {expected_cols}, got {len(row)}"
                        )
                    yield tuple(row[idx] for idx in indices)
            except (csv.Error, UnicodeError):
                raise CsvParseError(
                    f"Invalid CSV encoding or syntax in {name} at line {line_no + 1}; "
                    "source row omitted"
                ) from None
    finally:
        archive.close()


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while chunk := handle.read(_CHUNK_SIZE):
            digest.update(chunk)
    return digest.hexdigest()


def load_archive(
    dsn: str,
    root: Path,
    month: str,
    name: str,
    mode: ArchiveMode = "demo",
    offline: bool = False,
) -> dict[str, int | float | str]:
    """Stream one CNPJ archive into PostgreSQL ``raw.<table>`` inside an atomic transaction."""
    validate_month(month)
    validate_name(name)
    start = time.monotonic()

    zip_path = fetch_archive(root, month, name, mode=mode, offline=offline)
    sha256 = _file_sha256(zip_path)
    table_name = archive_table_name(name)
    target_columns = RAW_TABLE_COLUMNS[table_name]
    temp_name = f"_stage_{table_name}"

    col_defs = sql.SQL(", ").join(
        sql.SQL("{} TEXT NOT NULL").format(sql.Identifier(col)) for col in target_columns
    )
    col_list = sql.SQL(", ").join(sql.Identifier(col) for col in target_columns)

    rows = 0
    with open_connection(dsn) as conn:
        ensure_raw_schema(conn)
        with conn.transaction(), conn.cursor() as cur:
            cur.execute(
                sql.SQL("CREATE TEMP TABLE {} ({}) ON COMMIT DROP").format(
                    sql.Identifier(temp_name),
                    col_defs,
                )
            )
            copy_stmt = sql.SQL("COPY {} ({}) FROM STDIN").format(
                sql.Identifier(temp_name),
                col_list,
            )
            with cur.copy(copy_stmt) as copy:
                for row in iter_archive_rows(zip_path, name):
                    copy.write_row(row)
                    rows += 1

            if rows == 0:
                raise ValueError(f"Archive {name} for {month} produced 0 rows")

            cur.execute(
                sql.SQL("DELETE FROM {}.{} WHERE compet_month = %s AND source_file = %s").format(
                    sql.Identifier("raw"),
                    sql.Identifier(table_name),
                ),
                (month, name),
            )
            cur.execute(
                sql.SQL(
                    "INSERT INTO {}.{} (compet_month, source_file, {}) SELECT %s, %s, {} FROM {}"
                ).format(
                    sql.Identifier("raw"),
                    sql.Identifier(table_name),
                    col_list,
                    col_list,
                    sql.Identifier(temp_name),
                ),
                (month, name),
            )
            elapsed = round(time.monotonic() - start, 3)
            cur.execute(
                """
                INSERT INTO raw.ingestion_runs (
                    compet_month, source_file, row_count, archive_sha256, duration_seconds
                ) VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (compet_month, source_file) DO UPDATE SET
                    row_count = EXCLUDED.row_count,
                    archive_sha256 = EXCLUDED.archive_sha256,
                    duration_seconds = EXCLUDED.duration_seconds,
                    loaded_at = now()
                """,
                (month, name, rows, sha256, elapsed),
            )

    return {
        "file": name,
        "month": month,
        "mode": mode,
        "table": table_name,
        "rows": rows,
        "sha256": sha256,
        "seconds": round(time.monotonic() - start, 3),
    }
