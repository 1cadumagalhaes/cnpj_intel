"""Receita Federal CNPJ archive discovery, fetching, and deterministic demo seeding."""

from __future__ import annotations

import calendar
import csv
import datetime as dt
import hashlib
import io
import json
import os
import random
import re
import tempfile
import time
import urllib.parse
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path
from typing import Literal

import httpx

BASE_URL = "https://arquivos.receitafederal.gov.br/public.php/dav/files/YggdBLfdninEJX9/"
MONTH_RE = re.compile(r"^(\d{4})-(0[1-9]|1[0-2])$")

REFS: dict[str, int] = {"Cnaes.zip": 2, "Municipios.zip": 2, "Naturezas.zip": 2}
COMPANIES: dict[str, int] = {f"Empresas{i}.zip": 7 for i in range(10)}
ESTABS: dict[str, int] = {f"Estabelecimentos{i}.zip": 30 for i in range(10)}
KNOWN: dict[str, int] = {**REFS, **COMPANIES, **ESTABS}

SCHEMAS: dict[str, list[str]] = {
    **{n: ["codigo", "descricao"] for n in REFS},
    **{
        n: [
            "cnpj_basico",
            "razao_social",
            "natureza_juridica_codigo",
            "qualificacao_responsavel",
            "capital_social",
            "porte_empresa_codigo",
            "ente_federativo",
        ]
        for n in COMPANIES
    },
    **{
        n: [
            "cnpj_basico",
            "cnpj_ordem",
            "cnpj_dv",
            "identificador_matriz_filial",
            "nome_fantasia",
            "situacao_cadastral",
            "data_situacao_cadastral",
            "motivo_situacao_cadastral",
            "nome_cidade_exterior",
            "pais",
            "data_inicio_atividade",
            "cnae_fiscal_principal",
            "cnae_fiscal_secundaria",
            "tipo_logradouro",
            "logradouro",
            "numero",
            "complemento",
            "bairro",
            "cep",
            "uf",
            "municipio_codigo",
            "ddd1",
            "telefone1",
            "ddd2",
            "telefone2",
            "ddd_fax",
            "fax",
            "correio_eletronico",
            "situacao_especial",
            "data_situacao_especial",
        ]
        for n in ESTABS
    },
}

DEMO_ARCHIVES: tuple[str, ...] = (
    "Cnaes.zip",
    "Municipios.zip",
    "Naturezas.zip",
    "Empresas0.zip",
    "Empresas1.zip",
    "Estabelecimentos0.zip",
    "Estabelecimentos1.zip",
    "Estabelecimentos2.zip",
    "Estabelecimentos3.zip",
)

ArchiveMode = Literal["demo", "receita"]

MAX_PROPFIND_BYTES = 16 * 1024 * 1024
RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
MAX_RETRIES = 4
BASE_BACKOFF_SECONDS = 1.0
CHUNK_SIZE = 1024 * 1024

_DEMO_CNAES: tuple[tuple[str, str], ...] = (
    ("0111301", "Cultivo de arroz"),
    ("0115600", "Cultivo de soja"),
    ("0151201", "Criação de bovinos para corte"),
    ("0899199", "Extração de outros minerais não metálicos"),
    ("1011201", "Frigorífico - abate de bovinos"),
    ("4120400", "Construção de edifícios"),
    ("4511101", "Comércio a varejo de automóveis novos"),
    ("4711302", "Comércio varejista de mercadorias em geral"),
    ("4781400", "Comércio varejista de artigos do vestuário"),
    ("4930202", "Transporte rodoviário de carga"),
    ("5611201", "Restaurantes e similares"),
    ("6201501", "Desenvolvimento de programas de computador sob encomenda"),
    ("6202300", "Desenvolvimento e licenciamento de programas customizáveis"),
    ("6203100", "Desenvolvimento e licenciamento de programas não customizáveis"),
    ("6204000", "Consultoria em tecnologia da informação"),
    ("6209100", "Suporte técnico e manutenção em tecnologia da informação"),
    ("6311900", "Tratamento de dados e provedores de hospedagem"),
    ("6319400", "Portais e provedores de conteúdo na internet"),
    ("6911701", "Serviços advocatícios"),
    ("6920601", "Atividades de contabilidade"),
    ("7020400", "Atividades de consultoria em gestão empresarial"),
    ("7112000", "Serviços de engenharia"),
    ("7311400", "Agências de publicidade"),
    ("8211300", "Serviços combinados de escritório"),
    ("8630503", "Atividade médica ambulatorial restrita a consultas"),
)

_DEMO_MUNICIPIOS: tuple[tuple[str, str, str], ...] = (
    ("0001", "GUAJARA-MIRIM", "RO"),
    ("0003", "PORTO VELHO", "RO"),
    ("0100", "RIO BRANCO", "AC"),
    ("0255", "MANAUS", "AM"),
    ("0427", "BELEM", "PA"),
    ("0503", "PALMAS", "TO"),
    ("0921", "FORTALEZA", "CE"),
    ("1389", "NATAL", "RN"),
    ("2513", "RECIFE", "PE"),
    ("3550", "SALVADOR", "BA"),
    ("4123", "BELO HORIZONTE", "MG"),
    ("5705", "VITORIA", "ES"),
    ("6001", "RIO DE JANEIRO", "RJ"),
    ("7107", "SAO PAULO", "SP"),
    ("7535", "CURITIBA", "PR"),
    ("8105", "FLORIANOPOLIS", "SC"),
    ("8801", "PORTO ALEGRE", "RS"),
    ("9067", "CUIABA", "MT"),
    ("9151", "CAMPO GRANDE", "MS"),
    ("9373", "GOIANIA", "GO"),
    ("9701", "BRASILIA", "DF"),
    ("9999", "EXTERIOR", "EX"),
)

_DEMO_NATUREZAS: tuple[tuple[str, str], ...] = (
    ("0000", "Natureza jurídica não informada"),
    ("1015", "Órgão público do poder executivo federal"),
    ("2054", "Sociedade anônima fechada"),
    ("2062", "Sociedade empresária limitada"),
    ("2135", "Empresário (individual)"),
    ("2143", "Cooperativa"),
    ("2240", "Sociedade simples limitada"),
    ("2305", "Empresa individual de responsabilidade limitada"),
    ("3069", "Fundação privada"),
    ("3999", "Associação privada"),
)


def validate_month(month: str) -> str:
    """Reject anything that is not a calendar YYYY-MM before path or URL interpolation."""
    if not MONTH_RE.fullmatch(month):
        raise ValueError(f"Invalid month {month!r}; expected YYYY-MM")
    return month


def validate_name(name: str) -> str:
    """Reject archive names outside the 23 known sources before touching disk or network."""
    if name not in KNOWN:
        raise ValueError(f"Unknown source archive: {name!r}")
    return name


def month_end(month: str) -> str:
    """Return the ISO YYYY-MM-DD date for the final calendar day of ``month``."""
    year, month_number = (int(part) for part in validate_month(month).split("-"))
    return f"{year:04d}-{month_number:02d}-{calendar.monthrange(year, month_number)[1]:02d}"


def _cached_names(root: Path, month: str) -> list[str]:
    folder = root / "raw" / validate_month(month)
    if not folder.is_dir():
        return []
    return sorted({p.name for p in folder.glob("*.zip") if p.name in KNOWN})


def _write_csv_zip(target: Path, member_name: str, rows: list[list[str]]) -> None:
    """Write a single-member latin-1 semicolon-delimited ZIP atomically."""
    target.parent.mkdir(parents=True, exist_ok=True)
    buffer = io.StringIO(newline="")
    writer = csv.writer(
        buffer,
        delimiter=";",
        quotechar='"',
        quoting=csv.QUOTE_ALL,
        lineterminator="\n",
    )
    writer.writerows(rows)
    payload = buffer.getvalue().encode("latin-1")

    fd, tmp_name = tempfile.mkstemp(dir=target.parent, suffix=".zip.tmp")
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        with zipfile.ZipFile(tmp_path, mode="w", compression=zipfile.ZIP_DEFLATED) as archive:
            archive.writestr(member_name, payload)
        os.replace(tmp_path, target)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def _demo_dates(month: str) -> tuple[str, str, str]:
    end_date = dt.date.fromisoformat(month_end(month))
    recent = (end_date - dt.timedelta(days=60)).strftime("%Y%m%d")
    mid = (end_date - dt.timedelta(days=730)).strftime("%Y%m%d")
    old = (end_date - dt.timedelta(days=2555)).strftime("%Y%m%d")
    return recent, mid, old


def _build_demo_companies(rng: random.Random) -> tuple[list[list[str]], list[list[str]]]:
    portes = ("00", "01", "03", "05")
    natureza_codes = [code for code, _ in _DEMO_NATUREZAS]
    shard0: list[list[str]] = []
    shard1: list[list[str]] = []

    for idx in range(1, 1001):
        cnpj_basico = f"{idx:08d}"
        if idx == 1:
            nat, porte = "2062", "03"
        elif idx == 2:
            nat, porte = "2062", "01"
        else:
            nat = rng.choice(natureza_codes)
            porte = rng.choice(portes)
        row = [cnpj_basico, f"EMPRESA DEMO {cnpj_basico}", nat, "49", "10000,00", porte, ""]
        if idx <= 500:
            shard0.append(row)
        else:
            shard1.append(row)

    # Edge cases across shards: conflicting attribute for 00000001 and identical duplicate 00000002.
    shard1.append(["00000001", "EMPRESA DEMO 00000001", "2135", "49", "10000,00", "03", ""])
    shard1.append(["00000002", "EMPRESA DEMO 00000002", "2062", "49", "10000,00", "01", ""])
    return shard0, shard1


def _make_estab_row(
    *,
    cnpj_basico: str,
    cnpj_ordem: str,
    cnpj_dv: str,
    matriz_filial: str,
    situacao: str,
    data_inicio: str,
    cnae: str,
    uf: str,
    municipio: str,
) -> list[str]:
    return [
        cnpj_basico,
        cnpj_ordem,
        cnpj_dv,
        matriz_filial,
        "",
        situacao,
        data_inicio or "20200101",
        "00",
        "",
        "",
        data_inicio,
        cnae,
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        uf,
        municipio,
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
        "",
    ]


def _build_demo_establishments(rng: random.Random, month: str) -> list[list[list[str]]]:
    recent_d, mid_d, old_d = _demo_dates(month)
    cnae_codes = [code for code, _ in _DEMO_CNAES]
    br_munis = [(code, uf) for code, _, uf in _DEMO_MUNICIPIOS if uf != "EX"]
    dates_pool = [recent_d, mid_d, old_d]
    shards: list[list[list[str]]] = [[], [], [], []]

    for idx in range(2000):
        company_idx = (idx % 1000) + 1
        ordem_num = 1 if idx < 1000 else (idx // 1000) + 1
        cnpj_basico = f"{company_idx:08d}"
        cnpj_ordem = f"{ordem_num:04d}"
        cnpj_dv = f"{(company_idx * 7 + ordem_num) % 100:02d}"
        matriz_filial = "1" if ordem_num == 1 else "2"

        if idx % 200 == 0:
            uf, municipio = "EX", "9999"
        elif idx % 200 == 1:
            uf, municipio = "", "0000"
        else:
            municipio, uf = rng.choice(br_munis)

        data_inicio = "" if idx % 100 == 2 else rng.choice(dates_pool)

        if idx % 10 < 7:
            situacao = "02"
        elif idx % 10 < 9:
            situacao = "08"
        else:
            situacao = "04"

        cnae = rng.choice(cnae_codes)
        shards[idx // 500].append(
            _make_estab_row(
                cnpj_basico=cnpj_basico,
                cnpj_ordem=cnpj_ordem,
                cnpj_dv=cnpj_dv,
                matriz_filial=matriz_filial,
                situacao=situacao,
                data_inicio=data_inicio,
                cnae=cnae,
                uf=uf,
                municipio=municipio,
            )
        )
    return shards


def seed_demo_archives(root: Path, month: str, *, force: bool = False) -> list[str]:
    """Generate the 9 deterministic Receita-format demo ZIPs under ``root / 'raw' / month``."""
    validate_month(month)
    folder = root / "raw" / month
    folder.mkdir(parents=True, exist_ok=True)

    targets = [folder / name for name in DEMO_ARCHIVES]
    if not force and all(path.exists() for path in targets):
        return sorted(DEMO_ARCHIVES)

    # Non-cryptographic PRNG seeded strictly by competence month for deterministic demo output.
    rng = random.Random(int(month.replace("-", "")))  # noqa: S311
    empresas0, empresas1 = _build_demo_companies(rng)
    estab_shards = _build_demo_establishments(rng, month)

    datasets: dict[str, tuple[str, list[list[str]]]] = {
        "Cnaes.zip": ("Cnaes.csv", [[code, desc] for code, desc in _DEMO_CNAES]),
        "Municipios.zip": (
            "Municipios.csv",
            [[code, desc] for code, desc, _ in _DEMO_MUNICIPIOS],
        ),
        "Naturezas.zip": ("Naturezas.csv", [[code, desc] for code, desc in _DEMO_NATUREZAS]),
        "Empresas0.zip": ("Empresas0.csv", empresas0),
        "Empresas1.zip": ("Empresas1.csv", empresas1),
        "Estabelecimentos0.zip": ("Estabelecimentos0.csv", estab_shards[0]),
        "Estabelecimentos1.zip": ("Estabelecimentos1.csv", estab_shards[1]),
        "Estabelecimentos2.zip": ("Estabelecimentos2.csv", estab_shards[2]),
        "Estabelecimentos3.zip": ("Estabelecimentos3.csv", estab_shards[3]),
    }

    for name in DEMO_ARCHIVES:
        target = folder / name
        if force or not target.exists():
            member_name, rows = datasets[name]
            _write_csv_zip(target, member_name, rows)

    return sorted(DEMO_ARCHIVES)


def _retry_sleep(attempt: int) -> None:
    jitter = random.uniform(0.0, 0.5)  # noqa: S311
    time.sleep(BASE_BACKOFF_SECONDS * (2**attempt) + jitter)


def _propfind_xml(month: str) -> bytes:
    url = f"{BASE_URL}{month}/"
    headers = {"Depth": "1", "Content-Type": "application/xml"}
    with httpx.Client(timeout=60.0, follow_redirects=True) as client:
        for attempt in range(MAX_RETRIES + 1):
            try:
                with client.stream("PROPFIND", url, headers=headers, content=b"") as response:
                    if response.status_code in RETRYABLE_STATUS_CODES and attempt < MAX_RETRIES:
                        _retry_sleep(attempt)
                        continue
                    response.raise_for_status()
                    content_length = response.headers.get("content-length")
                    if content_length is not None and int(content_length) > MAX_PROPFIND_BYTES:
                        raise ValueError("PROPFIND response exceeds 16 MiB limit")
                    buf = bytearray()
                    for chunk in response.iter_bytes(65536):
                        buf.extend(chunk)
                        if len(buf) > MAX_PROPFIND_BYTES:
                            raise ValueError("PROPFIND response exceeds 16 MiB limit")
                    return bytes(buf)
            except httpx.TransportError:
                if attempt >= MAX_RETRIES:
                    raise
                _retry_sleep(attempt)
    raise RuntimeError("PROPFIND retry loop exited unexpectedly")


def _parse_propfind_names(payload: bytes, month: str) -> list[str]:
    lowered = payload.lower()
    if b"<!doctype" in lowered or b"<!entity" in lowered:
        raise ValueError("Rejected unsafe XML declarations in PROPFIND response")
    xml_root = ET.fromstring(payload)  # noqa: S314
    names = sorted(
        {
            Path(urllib.parse.unquote(href)).name
            for href in (elem.text for elem in xml_root.iter() if elem.tag.endswith("href"))
            if href and href.lower().endswith(".zip")
        }
        & set(KNOWN)
    )
    if not names:
        raise ValueError(f"No known source archives listed for {month}")
    return names


def discover_archives(
    root: Path,
    month: str,
    mode: ArchiveMode = "demo",
    offline: bool = False,
) -> list[str]:
    """List available archives for ``month`` in ``demo`` or ``receita`` mode."""
    validate_month(month)
    if mode not in ("demo", "receita"):
        raise ValueError(f"Unknown source mode: {mode!r}")

    if offline:
        cached = _cached_names(root, month)
        if not cached:
            raise FileNotFoundError(f"Offline mode: no cached ZIPs for {root / 'raw' / month}")
        return cached

    if mode == "demo":
        return seed_demo_archives(root, month)

    payload = _propfind_xml(month)
    return _parse_propfind_names(payload, month)


def _update_manifest(
    manifest_path: Path,
    name: str,
    *,
    sha256: str,
    etag: str | None,
    size_bytes: int,
) -> None:
    manifest: dict[str, dict[str, str | int | None]] = {}
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest[name] = {
        "sha256": sha256,
        "etag": etag,
        "size_bytes": size_bytes,
    }
    fd, tmp_name = tempfile.mkstemp(dir=manifest_path.parent, suffix=".json.tmp")
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        tmp_path.write_text(
            json.dumps(manifest, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        os.replace(tmp_path, manifest_path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def _download_receita_archive(target: Path, month: str, name: str) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    url = BASE_URL + month + "/" + urllib.parse.quote(name)

    with httpx.Client(timeout=180.0, follow_redirects=True) as client:
        for attempt in range(MAX_RETRIES + 1):
            fd, tmp_name = tempfile.mkstemp(dir=target.parent, suffix=".download")
            os.close(fd)
            tmp_path = Path(tmp_name)
            try:
                with client.stream("GET", url) as response:
                    if response.status_code in RETRYABLE_STATUS_CODES and attempt < MAX_RETRIES:
                        tmp_path.unlink(missing_ok=True)
                        _retry_sleep(attempt)
                        continue
                    response.raise_for_status()
                    expected_len_raw = response.headers.get("content-length")
                    expected_len = int(expected_len_raw) if expected_len_raw is not None else None
                    etag = response.headers.get("etag")
                    digest = hashlib.sha256()
                    written = 0
                    with tmp_path.open("wb") as dst:
                        for chunk in response.iter_bytes(CHUNK_SIZE):
                            dst.write(chunk)
                            digest.update(chunk)
                            written += len(chunk)
                    if expected_len is not None and written != expected_len:
                        raise ValueError(
                            f"Download size mismatch for {name}: "
                            f"expected {expected_len}, got {written}"
                        )
                    os.replace(tmp_path, target)
                    _update_manifest(
                        target.parent / ".manifest.json",
                        name,
                        sha256=digest.hexdigest(),
                        etag=etag,
                        size_bytes=written,
                    )
                    return
            except httpx.TransportError:
                tmp_path.unlink(missing_ok=True)
                if attempt >= MAX_RETRIES:
                    raise
                _retry_sleep(attempt)
            except BaseException:
                tmp_path.unlink(missing_ok=True)
                raise


def fetch_archive(
    root: Path,
    month: str,
    name: str,
    mode: ArchiveMode = "demo",
    offline: bool = False,
) -> Path:
    """Return local path to ``name`` for ``month``, seeding or downloading when online."""
    validate_month(month)
    validate_name(name)
    if mode not in ("demo", "receita"):
        raise ValueError(f"Unknown source mode: {mode!r}")

    target = root / "raw" / month / name
    if target.exists():
        return target
    if offline:
        raise FileNotFoundError(f"Offline mode: missing cached ZIP {target}")

    if mode == "demo":
        seed_demo_archives(root, month)
        if not target.exists():
            raise ValueError(f"Archive {name!r} is not part of the demo dataset")
        return target

    _download_receita_archive(target, month, name)
    return target
