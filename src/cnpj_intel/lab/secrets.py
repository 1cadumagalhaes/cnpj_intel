"""Local secret generation (0600, no trailing newlines) and declarative Kubernetes Secrets."""

from __future__ import annotations

import base64
import json
import os
import secrets
from collections.abc import Callable, Mapping
from pathlib import Path
from urllib.parse import quote

import yaml

from cnpj_intel.lab.config import LabError, assert_no_symlinks, run_cmd

SECRET_GENERATORS: dict[str, Callable[[], str]] = {
    "postgres-password": lambda: secrets.token_hex(24),
    "airflow-db-password": lambda: secrets.token_hex(24),
    "warehouse-db-password": lambda: secrets.token_hex(24),
    "keda-db-password": lambda: secrets.token_hex(24),
    "airflow-admin-password": lambda: secrets.token_hex(24),
    "airflow-fernet-key": lambda: base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii"),
    "airflow-api-secret": lambda: secrets.token_hex(24),
    "airflow-jwt-secret": lambda: secrets.token_hex(24),
    "airflow-web-secret": lambda: secrets.token_hex(24),
    "whodb-encryption-key": lambda: secrets.token_hex(32),
    "grafana-admin-password": lambda: secrets.token_hex(24),
    "fundamentals-token": lambda: secrets.token_hex(24),
}


def _write_secret_file(path: Path, value: str) -> None:
    tmp_path = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    assert_no_symlinks(path, tmp_path)
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(value)
        os.chmod(tmp_path, 0o600)
        os.replace(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def ensure_local_secrets(secrets_dir: Path) -> dict[str, str]:
    """Idempotently generate all local secret files with 0600 mode and no trailing newlines."""
    assert_no_symlinks(secrets_dir.parent, secrets_dir)
    secrets_dir.mkdir(parents=True, exist_ok=True)
    secrets_dir.chmod(0o700)

    resolved: dict[str, str] = {}
    for filename, generator in SECRET_GENERATORS.items():
        target = secrets_dir / filename
        assert_no_symlinks(target)
        if target.exists():
            if not target.is_file():
                raise LabError(f"Secret path exists and is not a regular file: {target}")
            target.chmod(0o600)
            existing = target.read_text(encoding="utf-8").rstrip("\r\n")
            if existing:
                resolved[filename] = existing
                continue
        value = generator()
        _write_secret_file(target, value)
        resolved[filename] = value
    return resolved


def apply_k8s_secret(
    kubeconfig: Path,
    context: str,
    namespace: str,
    name: str,
    data: Mapping[str, str],
) -> None:
    """Apply an Opaque Kubernetes Secret declaratively via kubectl stdin."""
    assert_no_symlinks(kubeconfig)
    manifest = {
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {
            "name": name,
            "namespace": namespace,
            "labels": {
                "app.kubernetes.io/part-of": "cnpj-intel",
                "app.kubernetes.io/owner": "cnpj-intel",
            },
        },
        "type": "Opaque",
        "stringData": dict(data),
    }
    yaml_text = yaml.safe_dump(manifest, sort_keys=False)
    run_cmd(
        [
            "kubectl",
            "--kubeconfig",
            str(kubeconfig),
            "--context",
            context,
            "apply",
            "-f",
            "-",
        ],
        input_text=yaml_text,
    )


def build_warehouse_secrets(values: Mapping[str, str]) -> dict[str, dict[str, str]]:
    """Build Secret payloads for namespace `data` (`postgres-bootstrap`, `whodb-profiles`)."""
    whodb_profiles = json.dumps(
        [
            {
                "alias": "warehouse",
                "host": "postgres.data.svc.cluster.local",
                "port": "5432",
                "user": "warehouse",
                "password": values["warehouse-db-password"],
                "database": "warehouse",
            },
            {
                "alias": "airflow",
                "host": "postgres.data.svc.cluster.local",
                "port": "5432",
                "user": "airflow",
                "password": values["airflow-db-password"],
                "database": "airflow",
            },
            {
                "alias": "keda_queue",
                "host": "postgres.data.svc.cluster.local",
                "port": "5432",
                "user": "keda",
                "password": values["keda-db-password"],
                "database": "keda_queue",
            },
        ]
    )
    return {
        "postgres-bootstrap": {
            "postgres-password": values["postgres-password"],
            "airflow-password": values["airflow-db-password"],
            "warehouse-password": values["warehouse-db-password"],
            "keda-password": values["keda-db-password"],
        },
        "whodb-profiles": {
            "postgres": whodb_profiles,
            "encryption-key": values["whodb-encryption-key"],
        },
    }


def build_postgres_exporter_secret(values: Mapping[str, str]) -> dict[str, str]:
    """Build the `postgres-exporter-auth` Secret payload for namespace `monitoring`."""
    password = quote(values["postgres-password"], safe="")
    return {
        "dsn": (
            f"postgresql://postgres:{password}"
            "@postgres.data.svc.cluster.local:5432/postgres?sslmode=disable"
        )
    }


def build_airflow_secrets(values: Mapping[str, str]) -> dict[str, dict[str, str]]:
    """Build Secret payloads for namespace `airflow`."""
    airflow_pw = quote(values["airflow-db-password"], safe="")
    warehouse_pw = quote(values["warehouse-db-password"], safe="")
    return {
        "airflow-metadata": {
            "connection": (
                f"postgresql+psycopg2://airflow:{airflow_pw}"
                "@postgres.data.svc.cluster.local:5432/airflow"
            )
        },
        "airflow-warehouse-conn": {
            "connection": (
                f"postgresql://warehouse:{warehouse_pw}"
                "@postgres.data.svc.cluster.local:5432/warehouse"
            ),
            "password": values["warehouse-db-password"],
        },
        "airflow-admin-auth": {
            "simple-auth-passwords.json": json.dumps({"admin": values["airflow-admin-password"]})
        },
        "airflow-fernet": {"fernet-key": values["airflow-fernet-key"]},
        "airflow-api-secret": {"api-secret-key": values["airflow-api-secret"]},
        "airflow-jwt-secret": {"jwt-secret": values["airflow-jwt-secret"]},
        "airflow-webserver-secret": {"webserver-secret-key": values["airflow-web-secret"]},
    }
