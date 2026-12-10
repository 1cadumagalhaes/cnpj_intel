"""Module deployments for Aula 2 (warehouse and fundamentals)."""

from __future__ import annotations

import subprocess
from collections.abc import Mapping, Sequence
from typing import Literal

from cnpj_intel.lab.cluster import verify_kubeconfig
from cnpj_intel.lab.config import KUBE_CONTEXT, LabError, LabPaths, run_cmd
from cnpj_intel.lab.secrets import (
    apply_k8s_secret,
    build_warehouse_secrets,
    ensure_local_secrets,
)

ModuleName = Literal["core", "warehouse", "fundamentals"]
VALID_MODULES: tuple[str, ...] = ("warehouse", "fundamentals")
CORE_MODULES: tuple[str, ...] = ("warehouse",)


def _cmd_err(exc: subprocess.CalledProcessError, action: str) -> LabError:
    detail = (exc.stderr or exc.stdout or str(exc)).strip()
    return LabError(f"{action} failed (exit {exc.returncode}): {detail}")


def _kubectl(
    paths: LabPaths,
    args: list[str],
    *,
    input_text: str | None = None,
    check: bool = True,
    timeout: float | None = 300,
) -> subprocess.CompletedProcess[str]:
    try:
        return run_cmd(
            ["kubectl", "--kubeconfig", str(paths.kubeconfig), "--context", KUBE_CONTEXT, *args],
            input_text=input_text,
            check=check,
            timeout=timeout,
        )
    except subprocess.CalledProcessError as exc:
        raise _cmd_err(exc, f"kubectl {' '.join(args[:3])}") from exc


def _rollout_status(paths: LabPaths, namespace: str, resource: str, *, timeout: str = "5m") -> None:
    _kubectl(
        paths,
        ["-n", namespace, "rollout", "status", resource, f"--timeout={timeout}"],
        timeout=360,
    )


def deploy_warehouse(paths: LabPaths, secrets: Mapping[str, str]) -> None:
    """Deploy PostgreSQL + WhoDB into namespace `data`."""
    _kubectl(paths, ["apply", "-f", str(paths.root / "infra/warehouse/namespace.yaml")])
    for name, data in build_warehouse_secrets(secrets).items():
        apply_k8s_secret(paths.kubeconfig, KUBE_CONTEXT, "data", name, data)
    _kubectl(paths, ["apply", "-f", str(paths.root / "infra/warehouse/postgres.yaml")])
    _kubectl(paths, ["apply", "-f", str(paths.root / "infra/warehouse/whodb.yaml")])
    _rollout_status(paths, "data", "deployment/postgres")
    _rollout_status(paths, "data", "deployment/whodb")


def deploy_fundamentals(paths: LabPaths, secrets: Mapping[str, str]) -> None:
    """Apply fundamentals namespace/pods/jobs and local secret."""
    _kubectl(paths, ["apply", "-f", str(paths.root / "infra/fundamentals/namespace.yaml")])
    apply_k8s_secret(
        paths.kubeconfig,
        KUBE_CONTEXT,
        "cnpj-intel",
        "fundamentals-secret",
        {"token": secrets["fundamentals-token"]},
    )


def resolve_modules(raw_modules: str | Sequence[str]) -> list[str]:
    """Expand 'core' alias and return selected modules in dependency order."""
    if isinstance(raw_modules, str):
        requested = [item.strip().lower() for item in raw_modules.split(",") if item.strip()]
    else:
        requested = [item.strip().lower() for item in raw_modules if item.strip()]

    if not requested:
        return list(CORE_MODULES)

    expanded: set[str] = set()
    for mod in requested:
        if mod == "core":
            expanded.update(CORE_MODULES)
        elif mod in VALID_MODULES:
            expanded.add(mod)
        else:
            raise LabError(
                f"Unknown module {mod!r}; valid modules: core, {', '.join(VALID_MODULES)}"
            )
    return [mod for mod in VALID_MODULES if mod in expanded]


def deploy_modules(paths: LabPaths, modules: str | Sequence[str]) -> list[str]:
    """Deploy selected lab modules in canonical order."""
    ordered = resolve_modules(modules)
    verify_kubeconfig(paths.kubeconfig)
    secrets = ensure_local_secrets(paths.secrets_dir)

    for module in ordered:
        if module == "warehouse":
            deploy_warehouse(paths, secrets)
        elif module == "fundamentals":
            deploy_fundamentals(paths, secrets)
    return ordered
