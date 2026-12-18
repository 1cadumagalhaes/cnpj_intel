"""Shared constants, path layout, safety guards, and subprocess wrapper for cnpj-lab."""

from __future__ import annotations

import hashlib
import os
import shutil
import subprocess
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

CLUSTER_NAME = "cnpj-intel"
KUBE_CONTEXT = "k3d-cnpj-intel"
KUBE_CLUSTER = KUBE_CONTEXT
KUBE_USER = f"admin@{KUBE_CONTEXT}"
REGISTRY_HOST = "k3d-cnpj-registry.localhost"
REGISTRY_PORT = 5111
IMAGE_NAME = "cnpj-intel-airflow"

AIRFLOW_CHART_VERSION = "1.22.0"
KEDA_CHART_VERSION = "2.17.2"
GRAFANA_CHART_VERSION = "8.11.3"
ARGOCD_VERSION = "v3.6.4"
ARGOCD_SHA256 = "e26d1a14dac27b38af2929a6936954da00f00d4b9721acae37d2fd1c59b2f88d"
WORKFLOWS_VERSION = "v4.1.7"

LOCAL_URLS: tuple[tuple[str, str], ...] = (
    ("Airflow UI / API", "http://127.0.0.1:18080"),
    ("WhoDB", "http://127.0.0.1:18081"),
    ("Grafana", "http://127.0.0.1:13000"),
    ("Prometheus", "http://127.0.0.1:19090"),
    ("Argo CD UI", "http://127.0.0.1:18443"),
    ("Argo Workflows UI", "http://127.0.0.1:12746"),
    ("Local Registry", f"http://127.0.0.1:{REGISTRY_PORT}"),
)


class LabError(RuntimeError):
    """Domain error raised for safe, actionable cnpj-lab failures."""


def discover_repo_root(start: Path | None = None) -> Path:
    """Locate repository root by searching upward for pyproject.toml and infra/k3d/cluster.yaml."""
    candidates = [start or Path.cwd(), Path(__file__).resolve().parent]
    for base in candidates:
        resolved = base.resolve()
        for parent in (resolved, *resolved.parents):
            if (parent / "pyproject.toml").is_file() and (
                parent / "infra" / "k3d" / "cluster.yaml"
            ).is_file():
                return parent
    return (start or Path.cwd()).resolve()


@dataclass(frozen=True, slots=True)
class LabPaths:
    """Repository-local paths used by cnpj-lab."""

    root: Path
    local_dir: Path
    k3d_dir: Path
    kubeconfig: Path
    cluster_yaml: Path
    secrets_dir: Path
    helm_config: Path
    helm_cache: Path
    helm_data: Path
    git_origin_dir: Path
    git_origin_repo: Path
    argo_cache: Path
    alerts_log: Path

    previous_context: Path

    @classmethod
    def from_root(cls, root: Path | None = None) -> LabPaths:
        """Build LabPaths anchored at the given or discovered repository root."""
        repo_root = (root if root is not None else discover_repo_root()).resolve()
        local_dir = repo_root / ".local"
        k3d_dir = local_dir / "k3d"
        helm_dir = local_dir / "helm"
        git_origin_dir = local_dir / "git-origin"
        return cls(
            root=repo_root,
            local_dir=local_dir,
            k3d_dir=k3d_dir,
            kubeconfig=k3d_dir / "kubeconfig",
            cluster_yaml=k3d_dir / "cluster.yaml",
            secrets_dir=local_dir / "secrets",
            helm_config=helm_dir / "config",
            helm_cache=helm_dir / "cache",
            helm_data=helm_dir / "data",
            git_origin_dir=git_origin_dir,
            git_origin_repo=git_origin_dir / "repo.git",
            argo_cache=local_dir / "argo" / "cache",
            alerts_log=local_dir / "alerts" / "alertas.log",
            previous_context=local_dir / "kubectl-previous-context",
        )

    @property
    def k3d_template(self) -> Path:
        return self.root / "infra" / "k3d" / "cluster.yaml"

    @property
    def dags_dir(self) -> Path:
        return self.root / "dags"

    @property
    def env_file(self) -> Path:
        return self.root / ".env"


def assert_no_symlinks(*paths: Path) -> None:
    """Refuse symlinks on .local state paths and their intermediate segments."""
    for path in paths:
        if path.is_symlink():
            raise LabError(f"Refusing symlinked local state path: {path}")


def assert_safe_local_tree(paths: LabPaths, *targets: Path) -> None:
    """Check paths.local_dir and every ancestor down to each target for symlinks."""
    to_check: list[Path] = [paths.local_dir]
    for target in targets:
        try:
            rel = target.relative_to(paths.local_dir)
        except ValueError:
            to_check.append(target)
            continue
        cur = paths.local_dir
        for part in rel.parts:
            cur = cur / part
            to_check.append(cur)
    assert_no_symlinks(*to_check)


def repo_identity(root: Path) -> str:
    """Return deterministic 16-char SHA-256 fingerprint of the canonical repo root."""
    canonical = str(root.resolve()).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()[:16]


def default_kubeconfig_path() -> Path:
    """Return kubectl's active default kubeconfig path, honoring $KUBECONFIG."""
    raw = os.environ.get("KUBECONFIG", "")
    candidates = [Path(part).expanduser() for part in raw.split(os.pathsep) if part.strip()]
    for candidate in candidates:
        if candidate.exists():
            return candidate
    if candidates:
        return candidates[-1]
    return Path.home() / ".kube" / "config"


def build_env(extra: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return environment dict with ~/.local/bin prepended to PATH."""
    env = dict(os.environ)
    local_bin = str(Path.home() / ".local" / "bin")
    current_path = env.get("PATH", "")
    parts = [p for p in current_path.split(os.pathsep) if p]
    if local_bin not in parts:
        env["PATH"] = os.pathsep.join([local_bin, *parts]) if parts else local_bin
    if extra:
        env.update(extra)
    return env


def run_cmd(
    cmd: list[str],
    *,
    env: Mapping[str, str] | None = None,
    input_text: str | None = None,
    capture: bool = True,
    stream: bool = False,
    check: bool = True,
    timeout: float | None = None,
    cwd: Path | None = None,
) -> subprocess.CompletedProcess[str]:
    """Execute a command safely with ~/.local/bin in PATH."""
    if not cmd:
        raise ValueError("Command list must not be empty")
    merged_env = build_env(env)
    executable = cmd[0]
    if not Path(executable).is_absolute():
        resolved = shutil.which(executable, path=merged_env["PATH"])
        if resolved is None:
            if check:
                raise LabError(f"Required executable not found in PATH: {executable}")
            return subprocess.CompletedProcess(
                args=cmd,
                returncode=127,
                stdout="" if capture else None,
                stderr=f"Executable not found: {executable}" if capture else None,
            )
        resolved_cmd = [resolved, *cmd[1:]]
    else:
        resolved_cmd = list(cmd)

    return subprocess.run(  # noqa: S603
        resolved_cmd,
        env=merged_env,
        input=input_text,
        text=True,
        capture_output=capture and not stream,
        check=check,
        timeout=timeout,
        cwd=str(cwd) if cwd is not None else None,
    )
