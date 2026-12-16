"""Unit tests for cnpj_intel.sources discovery, fetching, and demo seeding."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import zipfile
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest

from cnpj_intel import sources
from cnpj_intel.sources import (
    DEMO_ARCHIVES,
    MAX_PROPFIND_BYTES,
    discover_archives,
    fetch_archive,
    month_end,
    seed_demo_archives,
    validate_month,
    validate_name,
)


def _read_zip_rows(zip_path: Path) -> list[list[str]]:
    with zipfile.ZipFile(zip_path) as archive:
        members = [m for m in archive.infolist() if not m.is_dir()]
        assert len(members) == 1
        with archive.open(members[0]) as raw:
            text = io.TextIOWrapper(raw, encoding="latin-1", newline="")
            return list(csv.reader(text, delimiter=";", quotechar='"', doublequote=True))


@pytest.mark.parametrize("month", ["2026-01", "2024-02", "2026-11", "2025-12"])
def test_validate_month_accepts_valid(month: str) -> None:
    assert validate_month(month) == month


@pytest.mark.parametrize(
    "bad_month",
    ["2026-13", "2026-00", "../2026-11", "2026-11/../", "202611", "2026-1", "", "abcd-ef"],
)
def test_validate_month_rejects_invalid(bad_month: str) -> None:
    with pytest.raises(ValueError, match="Invalid month"):
        validate_month(bad_month)


@pytest.mark.parametrize(
    "name",
    ["Cnaes.zip", "Municipios.zip", "Naturezas.zip", "Empresas0.zip", "Estabelecimentos9.zip"],
)
def test_validate_name_accepts_known(name: str) -> None:
    assert validate_name(name) == name


@pytest.mark.parametrize(
    "bad_name",
    [
        "../Estabelecimentos1.zip",
        "Empresas10.zip",
        "Estabelecimentos10.zip",
        "Desconhecido.zip",
        "Empresas0.zip/../../x",
        "",
    ],
)
def test_validate_name_rejects_unknown(bad_name: str) -> None:
    with pytest.raises(ValueError, match="Unknown source archive"):
        validate_name(bad_name)


@pytest.mark.parametrize(
    ("month", "expected"),
    [
        ("2024-02", "2024-02-29"),
        ("2025-02", "2025-02-28"),
        ("2026-04", "2026-04-30"),
        ("2026-11", "2026-11-30"),
        ("2026-12", "2026-12-31"),
    ],
)
def test_month_end(month: str, expected: str) -> None:
    assert month_end(month) == expected


def test_seed_demo_archives_deterministic_and_idempotent(tmp_path: Path) -> None:
    root_a = tmp_path / "a"
    root_b = tmp_path / "b"

    names_a = seed_demo_archives(root_a, "2026-11")
    names_b = seed_demo_archives(root_b, "2026-11")
    assert names_a == sorted(DEMO_ARCHIVES)
    assert names_b == sorted(DEMO_ARCHIVES)
    assert len(names_a) == 9

    folder_a = root_a / "raw" / "2026-11"
    for name in DEMO_ARCHIVES:
        assert (folder_a / name).is_file()
        assert _read_zip_rows(folder_a / name) == _read_zip_rows(root_b / "raw" / "2026-11" / name)

    # Idempotent re-run leaves existing files untouched when force=False.
    sentinel = folder_a / "Cnaes.zip"
    mtime_before = sentinel.stat().st_mtime_ns
    bytes_before = sentinel.read_bytes()
    seed_demo_archives(root_a, "2026-11", force=False)
    assert sentinel.stat().st_mtime_ns == mtime_before
    assert sentinel.read_bytes() == bytes_before


def test_seed_demo_archives_edge_cases_and_leading_zeros(tmp_path: Path) -> None:
    seed_demo_archives(tmp_path, "2026-11")
    folder = tmp_path / "raw" / "2026-11"

    emp0 = _read_zip_rows(folder / "Empresas0.zip")
    emp1 = _read_zip_rows(folder / "Empresas1.zip")
    all_emp = emp0 + emp1
    assert len(all_emp) == 1002

    # Leading zeros preserved.
    assert emp0[0][0] == "00000001"
    assert emp0[1][0] == "00000002"

    # Conflicting duplicate for 00000001 across Empresas0 and Empresas1.
    rows_0001 = [row for row in all_emp if row[0] == "00000001"]
    assert len(rows_0001) == 2
    assert rows_0001[0][2] != rows_0001[1][2]

    # Identical duplicate for 00000002 across Empresas0 and Empresas1.
    rows_0002 = [row for row in all_emp if row[0] == "00000002"]
    assert len(rows_0002) == 2
    assert rows_0002[0] == rows_0002[1]

    # Establishments contain EX, empty UF, empty data_inicio_atividade, and leading zeros.
    estabs = [row for i in range(4) for row in _read_zip_rows(folder / f"Estabelecimentos{i}.zip")]
    assert len(estabs) == 2000
    assert estabs[0][0] == "00000001"
    assert estabs[0][1] == "0001"
    assert any(row[19] == "EX" for row in estabs)
    assert any(row[19] == "" for row in estabs)
    assert any(row[10] == "" for row in estabs)


class _FakeStreamResponse:
    def __init__(
        self,
        *,
        status_code: int = 200,
        headers: dict[str, str] | None = None,
        chunks: list[bytes] | None = None,
    ) -> None:
        self.status_code = status_code
        self.headers = headers or {}
        self._chunks = chunks or []

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            request = httpx.Request("GET", "https://example.test/")
            response = httpx.Response(self.status_code, request=request)
            raise httpx.HTTPStatusError("HTTP error", request=request, response=response)

    def iter_bytes(self, _chunk_size: int = 65536) -> Iterator[bytes]:
        yield from self._chunks


class _FakeHttpxClient:
    def __init__(
        self,
        responses: list[_FakeStreamResponse],
        recorded: list[tuple[str, str]],
    ) -> None:
        self._responses = responses
        self._recorded = recorded

    def __enter__(self) -> _FakeHttpxClient:
        return self

    def __exit__(self, *args: object) -> bool:
        return False

    @contextmanager
    def stream(self, method: str, url: str, **_kwargs: Any) -> Generator[_FakeStreamResponse]:
        self._recorded.append((method, url))
        yield self._responses.pop(0)


def test_discover_archives_demo_and_offline(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="Offline mode"):
        discover_archives(tmp_path, "2026-11", offline=True)

    names = discover_archives(tmp_path, "2026-11", mode="demo")
    assert names == sorted(DEMO_ARCHIVES)

    # Offline returns only known cached ZIPs.
    (tmp_path / "raw" / "2026-11" / "Unknown.zip").write_bytes(b"ignored")
    assert discover_archives(tmp_path, "2026-11", offline=True) == sorted(DEMO_ARCHIVES)


def test_discover_archives_receita_propfind_and_retries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    xml = (
        b'<?xml version="1.0" encoding="utf-8"?>'
        b'<d:multistatus xmlns:d="DAV:">'
        b"<d:response><d:href>/public.php/dav/files/X/2026-11/</d:href></d:response>"
        b"<d:response><d:href>/public.php/dav/files/X/2026-11/Empresas0.zip</d:href></d:response>"
        b"<d:response><d:href>/public.php/dav/files/X/2026-11/Cnaes.zip</d:href></d:response>"
        b"<d:response><d:href>/public.php/dav/files/X/2026-11/Extra.zip</d:href></d:response>"
        b"</d:multistatus>"
    )
    responses = [
        _FakeStreamResponse(status_code=429),
        _FakeStreamResponse(status_code=503),
        _FakeStreamResponse(status_code=200, chunks=[xml[:50], xml[50:]]),
    ]
    recorded: list[tuple[str, str]] = []
    sleeps: list[int] = []

    monkeypatch.setattr(
        sources.httpx,
        "Client",
        lambda **_kwargs: _FakeHttpxClient(responses, recorded),
    )
    monkeypatch.setattr(sources, "_retry_sleep", lambda attempt: sleeps.append(attempt))

    names = discover_archives(tmp_path, "2026-11", mode="receita")
    assert names == ["Cnaes.zip", "Empresas0.zip"]
    assert sleeps == [0, 1]
    assert len(recorded) == 3
    assert all(method == "PROPFIND" for method, _ in recorded)


@pytest.mark.parametrize(
    "bad_xml",
    [
        b'<?xml version="1.0"?><!DOCTYPE foo><d:multistatus xmlns:d="DAV:"/>',
        b'<?xml version="1.0"?><!ENTITY xxe "bad"><d:multistatus xmlns:d="DAV:"/>',
    ],
)
def test_discover_archives_rejects_unsafe_xml(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, bad_xml: bytes
) -> None:
    responses = [_FakeStreamResponse(status_code=200, chunks=[bad_xml])]
    monkeypatch.setattr(
        sources.httpx,
        "Client",
        lambda **_kwargs: _FakeHttpxClient(responses, []),
    )
    with pytest.raises(ValueError, match="unsafe XML"):
        discover_archives(tmp_path, "2026-11", mode="receita")


def test_discover_archives_rejects_oversized_propfind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    header_too_big = [
        _FakeStreamResponse(
            status_code=200,
            headers={"content-length": str(MAX_PROPFIND_BYTES + 1)},
            chunks=[],
        )
    ]
    monkeypatch.setattr(
        sources.httpx,
        "Client",
        lambda **_kwargs: _FakeHttpxClient(header_too_big, []),
    )
    with pytest.raises(ValueError, match="16 MiB"):
        discover_archives(tmp_path, "2026-11", mode="receita")

    stream_too_big = [
        _FakeStreamResponse(
            status_code=200,
            chunks=[b"x" * (MAX_PROPFIND_BYTES + 1)],
        )
    ]
    monkeypatch.setattr(
        sources.httpx,
        "Client",
        lambda **_kwargs: _FakeHttpxClient(stream_too_big, []),
    )
    with pytest.raises(ValueError, match="16 MiB"):
        discover_archives(tmp_path, "2026-11", mode="receita")


def test_fetch_archive_receita_streams_and_updates_manifest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    payload_a = b"PK\x03\x04fake-zip-chunk-1"
    payload_b = b"fake-zip-chunk-2"
    full_payload = payload_a + payload_b
    responses = [
        _FakeStreamResponse(
            status_code=200,
            headers={"content-length": str(len(full_payload)), "etag": '"etag-123"'},
            chunks=[payload_a, payload_b],
        )
    ]
    recorded: list[tuple[str, str]] = []
    monkeypatch.setattr(
        sources.httpx,
        "Client",
        lambda **_kwargs: _FakeHttpxClient(responses, recorded),
    )

    out_path = fetch_archive(tmp_path, "2026-11", "Cnaes.zip", mode="receita")
    assert out_path == tmp_path / "raw" / "2026-11" / "Cnaes.zip"
    assert out_path.read_bytes() == full_payload
    assert recorded == [
        ("GET", f"{sources.BASE_URL}2026-11/Cnaes.zip"),
    ]

    manifest_path = out_path.parent / ".manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["Cnaes.zip"] == {
        "sha256": hashlib.sha256(full_payload).hexdigest(),
        "etag": '"etag-123"',
        "size_bytes": len(full_payload),
    }


def test_fetch_archive_receita_content_length_mismatch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    responses = [
        _FakeStreamResponse(
            status_code=200,
            headers={"content-length": "999"},
            chunks=[b"short"],
        )
    ]
    monkeypatch.setattr(
        sources.httpx,
        "Client",
        lambda **_kwargs: _FakeHttpxClient(responses, []),
    )

    with pytest.raises(ValueError, match="Download size mismatch"):
        fetch_archive(tmp_path, "2026-11", "Cnaes.zip", mode="receita")

    target = tmp_path / "raw" / "2026-11" / "Cnaes.zip"
    assert not target.exists()
    assert not (target.parent / ".manifest.json").exists()
