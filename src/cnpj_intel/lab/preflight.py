"""Portable Linux and WSL2 preflight checks for cnpj-lab."""

from __future__ import annotations

import json
import re
import shutil
import socket
import subprocess
from collections.abc import Callable
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Literal

from cnpj_intel.lab.config import CLUSTER_NAME, build_env, run_cmd

CheckStatus = Literal["ok", "warn", "fail"]

REQUIRED_BINARIES: tuple[str, ...] = ("docker", "k3d", "kubectl", "helm", "git")
WSL_WINDOWS_SENSITIVE: frozenset[str] = frozenset({"docker", "kubectl", "helm", "k3d"})
DEFAULT_PORTS: tuple[int, ...] = (18080, 18081, 13000, 19090, 18443, 12746, 5111)
K8S_TOOLS_INSTALL_HINT = (
    "bash tools/wsl/02-install-k8s-tools.sh (kubectl, k3d, helm, kubeconform -> ~/.local/bin)"
)
DBT_FUSION_INSTALL_HINT = (
    "bash tools/wsl/03-install-python-dbt.sh (uv, Python 3.13, dbt Fusion 2.0.18)"
)
AUDIT_HINT = "bash tools/wsl/install-all.sh --check-only"
BINARY_INSTALL_HINTS: dict[str, str] = {
    "docker": (
        "Docker Desktop for Windows with 'Use the WSL 2 based engine' + WSL integration "
        "(see tools/wsl/README.md), or Docker Engine inside WSL2"
    ),
    "git": "bash tools/wsl/01-base-apt.sh (apt: git, gh, jq, make + inotify limits)",
    "k3d": K8S_TOOLS_INSTALL_HINT,
    "kubectl": K8S_TOOLS_INSTALL_HINT,
    "helm": K8S_TOOLS_INSTALL_HINT,
}
# Accepts both the dbt Fusion branding (`dbt-fusion 2.0.x`) and the 2.x GA output (`dbt 2.0.18`),
# while rejecting dbt-core builds (`Core:\n  - installed: 1.x`) and 1.x output.
_DBT_FUSION_VERSION_RE = re.compile(r"(?i)(dbt-fusion|\bdbt\s+2\.)")
MIN_DOCKER_MEM_GIB = 6.0


@dataclass(frozen=True, slots=True)
class CheckResult:
    """Outcome of a single preflight check."""

    name: str
    status: CheckStatus
    detail: str


def detect_wsl2(proc_version_text: str | None = None) -> bool:
    """Detect whether the current environment runs under Microsoft WSL2."""
    if proc_version_text is None:
        try:
            proc_version_text = Path("/proc/version").read_text(encoding="utf-8")
        except OSError:
            return False
    lowered = proc_version_text.lower()
    return "microsoft" in lowered or "wsl2" in lowered


def check_repo_filesystem(root: Path, is_wsl2: bool) -> CheckResult:
    """Fail if running inside WSL2 on a /mnt/ Windows DrvFs mount."""
    resolved = root.resolve()
    if is_wsl2 and str(resolved).startswith("/mnt/"):
        return CheckResult(
            name="repo_filesystem",
            status="fail",
            detail=(
                f"Repository path {resolved} is on Windows /mnt/ (DrvFs/9p), which breaks "
                "chmod 600 and severely degrades I/O. Clone inside WSL2 ext4 (e.g. ~/work/...)."
            ),
        )
    return CheckResult(
        name="repo_filesystem",
        status="ok",
        detail=f"Repository on native filesystem ({resolved})",
    )


def check_binaries(
    which_fn: Callable[[str], str | None] | None = None,
    is_wsl2: bool = False,
    run_fn: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> list[CheckResult]:
    """Verify required CLI tools and optional kubeconform / dbt-fusion."""
    lookup = which_fn or (lambda name: shutil.which(name, path=build_env()["PATH"]))
    runner = run_fn or run_cmd
    results: list[CheckResult] = []

    for binary in REQUIRED_BINARIES:
        resolved = lookup(binary)
        if not resolved:
            results.append(
                CheckResult(
                    name=f"bin:{binary}",
                    status="fail",
                    detail=(
                        f"Required binary '{binary}' not found in PATH or ~/.local/bin. "
                        f"Install: {BINARY_INSTALL_HINTS.get(binary, K8S_TOOLS_INSTALL_HINT)}"
                    ),
                )
            )
            continue
        if is_wsl2 and binary in WSL_WINDOWS_SENSITIVE and resolved.lower().endswith(".exe"):
            results.append(
                CheckResult(
                    name=f"bin:{binary}",
                    status="fail",
                    detail=(
                        f"'{binary}' resolved to Windows executable ({resolved}) via WSL interop. "
                        "Install the Linux binary inside WSL2 (e.g. ~/.local/bin or "
                        "/usr/local/bin) so it precedes Windows PATH entries."
                    ),
                )
            )
            continue
        results.append(CheckResult(name=f"bin:{binary}", status="ok", detail=resolved))

    kubeconform_path = lookup("kubeconform")
    if kubeconform_path:
        results.append(CheckResult(name="bin:kubeconform", status="ok", detail=kubeconform_path))
    else:
        results.append(
            CheckResult(
                name="bin:kubeconform",
                status="warn",
                detail=(
                    "Optional 'kubeconform' not found; local Kubernetes manifest schema "
                    f"validation skipped. Install: {K8S_TOOLS_INSTALL_HINT}"
                ),
            )
        )

    dbt_path = lookup("dbt")
    if not dbt_path:
        results.append(
            CheckResult(
                name="bin:dbt",
                status="warn",
                detail=f"Optional 'dbt' not found. Install: {DBT_FUSION_INSTALL_HINT}",
            )
        )
    else:
        proc = runner([dbt_path, "--version"], check=False, timeout=15)
        output = f"{proc.stdout or ''}\n{proc.stderr or ''}".strip()
        if proc.returncode == 0 and _DBT_FUSION_VERSION_RE.search(output):
            first_line = output.splitlines()[0] if output else "dbt-fusion"
            results.append(
                CheckResult(name="bin:dbt", status="ok", detail=f"{dbt_path} ({first_line})")
            )
        else:
            results.append(
                CheckResult(
                    name="bin:dbt",
                    status="warn",
                    detail=(
                        f"'dbt' found at {dbt_path} but dbt-fusion was not detected. "
                        f"Install: {DBT_FUSION_INSTALL_HINT}"
                    ),
                )
            )

    return results


def check_docker_daemon(
    run_fn: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> list[CheckResult]:
    """Check Docker daemon reachability, memory budget, and host architecture."""
    runner = run_fn or run_cmd
    proc = runner(["docker", "info", "--format", "{{json .}}"], check=False, timeout=15)
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "daemon unreachable").strip()
        return [
            CheckResult(
                name="docker_daemon",
                status="fail",
                detail=f"Docker daemon unreachable: {err}",
            )
        ]

    try:
        info = json.loads(proc.stdout or "{}")
    except json.JSONDecodeError as exc:
        return [
            CheckResult(
                name="docker_daemon",
                status="fail",
                detail=f"Invalid JSON from `docker info`: {exc}",
            )
        ]

    if not isinstance(info, dict) or info.get("ServerErrors"):
        return [
            CheckResult(
                name="docker_daemon",
                status="fail",
                detail=f"Docker daemon reported errors: {info.get('ServerErrors')}",
            )
        ]

    results: list[CheckResult] = [
        CheckResult(name="docker_daemon", status="ok", detail="Docker daemon reachable")
    ]

    mem_bytes = int(info.get("MemTotal") or 0)
    mem_gib = mem_bytes / (1024**3)
    if mem_bytes <= 0:
        results.append(
            CheckResult(
                name="docker_memory",
                status="warn",
                detail="Could not determine Docker MemTotal",
            )
        )
    elif mem_gib < MIN_DOCKER_MEM_GIB:
        results.append(
            CheckResult(
                name="docker_memory",
                status="warn",
                detail=(
                    f"Docker MemTotal is {mem_gib:.1f} GiB (< 6.0 GiB). "
                    "On WSL2/Docker Desktop, increase memory in %UserProfile%\\.wslconfig "
                    "(e.g. [wsl2] memory=8GB)."
                ),
            )
        )
    else:
        results.append(
            CheckResult(
                name="docker_memory",
                status="ok",
                detail=f"Docker MemTotal={mem_gib:.1f} GiB",
            )
        )

    raw_arch = str(info.get("Architecture") or "unknown").lower()
    arch_map = {"x86_64": "amd64", "amd64": "amd64", "aarch64": "arm64", "arm64": "arm64"}
    arch = arch_map.get(raw_arch, raw_arch)
    arch_status: CheckStatus = "ok" if arch in {"amd64", "arm64"} else "warn"
    results.append(
        CheckResult(name="docker_arch", status=arch_status, detail=f"Architecture={arch}")
    )
    return results


def check_inotify(read_text_fn: Callable[[Path], str] | None = None) -> CheckResult:
    """Check Linux inotify limits when procfs sysctls are readable."""
    reader = read_text_fn or (lambda p: p.read_text(encoding="utf-8"))
    instances_path = Path("/proc/sys/fs/inotify/max_user_instances")
    watches_path = Path("/proc/sys/fs/inotify/max_user_watches")
    try:
        instances = int(reader(instances_path).strip())
        watches = int(reader(watches_path).strip())
    except (OSError, ValueError):
        return CheckResult(
            name="inotify",
            status="ok",
            detail="inotify sysctls unavailable or unreadable; skipped",
        )

    if instances <= 128:
        return CheckResult(
            name="inotify",
            status="warn",
            detail=(
                f"fs.inotify.max_user_instances={instances} (<= 128); k3s/Pods may hit "
                "too many open files. Run: sudo sysctl -w fs.inotify.max_user_instances=512 "
                "fs.inotify.max_user_watches=524288"
            ),
        )
    return CheckResult(
        name="inotify",
        status="ok",
        detail=f"max_user_instances={instances}, max_user_watches={watches}",
    )


def _can_bind_localhost(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def _is_lab_cluster_running(
    run_fn: Callable[..., subprocess.CompletedProcess[str]] | None = None,
) -> bool:
    runner = run_fn or run_cmd
    proc = runner(["k3d", "cluster", "list", "-o", "json"], check=False, timeout=10)
    if proc.returncode != 0:
        return False
    try:
        clusters = json.loads(proc.stdout or "[]")
    except json.JSONDecodeError:
        return False
    if not isinstance(clusters, list):
        return False
    return any(
        isinstance(item, dict)
        and item.get("name") == CLUSTER_NAME
        and int(item.get("serversRunning", 0)) > 0
        for item in clusters
    )


def check_ports(
    ports: tuple[int, ...] = DEFAULT_PORTS,
    *,
    cluster_running_fn: Callable[[], bool] | None = None,
    bind_fn: Callable[[int], bool] | None = None,
) -> list[CheckResult]:
    """Check whether required loopback ports are free (or held by a running lab cluster)."""
    binder = bind_fn or _can_bind_localhost
    cluster_up = cluster_running_fn() if cluster_running_fn is not None else False
    results: list[CheckResult] = []
    for port in ports:
        if binder(port):
            results.append(
                CheckResult(
                    name=f"port:{port}",
                    status="ok",
                    detail=f"127.0.0.1:{port} available",
                )
            )
        elif cluster_up:
            results.append(
                CheckResult(
                    name=f"port:{port}",
                    status="ok",
                    detail=f"127.0.0.1:{port} in use (cluster '{CLUSTER_NAME}' is running)",
                )
            )
        else:
            results.append(
                CheckResult(
                    name=f"port:{port}",
                    status="fail",
                    detail=f"127.0.0.1:{port} is already bound by another process",
                )
            )
    return results


def run_preflight(
    root: Path,
    *,
    is_wsl2: bool | None = None,
    which_fn: Callable[[str], str | None] | None = None,
    run_fn: Callable[..., subprocess.CompletedProcess[str]] | None = None,
    read_text_fn: Callable[[Path], str] | None = None,
    cluster_running_fn: Callable[[], bool] | None = None,
    bind_fn: Callable[[int], bool] | None = None,
) -> list[CheckResult]:
    """Execute all preflight checks and return structured CheckResult entries."""
    wsl2 = detect_wsl2() if is_wsl2 is None else is_wsl2
    results: list[CheckResult] = [check_repo_filesystem(root, wsl2)]
    results.extend(check_binaries(which_fn=which_fn, is_wsl2=wsl2, run_fn=run_fn))
    results.extend(check_docker_daemon(run_fn=run_fn))
    results.append(check_inotify(read_text_fn=read_text_fn))
    running_fn = cluster_running_fn or (lambda: _is_lab_cluster_running(run_fn=run_fn))
    results.extend(check_ports(cluster_running_fn=running_fn, bind_fn=bind_fn))
    return results


def has_failures(results: list[CheckResult]) -> bool:
    """Return True if any check failed."""
    return any(item.status == "fail" for item in results)


def format_preflight_human(results: list[CheckResult]) -> str:
    """Format check results as a readable terminal report."""
    tags = {"ok": "[OK]  ", "warn": "[WARN]", "fail": "[FAIL]"}
    lines = [f"{tags[item.status]} {item.name}: {item.detail}" for item in results]
    ok_count = sum(1 for item in results if item.status == "ok")
    warn_count = sum(1 for item in results if item.status == "warn")
    fail_count = sum(1 for item in results if item.status == "fail")
    lines.append(f"Summary: {ok_count} ok, {warn_count} warn, {fail_count} fail")
    if fail_count or warn_count:
        lines.append(f"Next: install/repair the WSL2 toolchain, then re-run. Audit: {AUDIT_HINT}")
    return "\n".join(lines)


def format_preflight_json(results: list[CheckResult]) -> str:
    """Format check results as JSON."""
    payload = {
        "ok": not has_failures(results),
        "checks": [asdict(item) for item in results],
    }
    return json.dumps(payload, indent=2)
