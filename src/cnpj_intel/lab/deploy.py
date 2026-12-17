"""Module deployments for Aula 3 (warehouse, airflow, fundamentals)."""

from __future__ import annotations

import json
import subprocess
from collections.abc import Mapping, Sequence

import yaml

from cnpj_intel.lab.cluster import build_and_push_image, sync_git_bundle, verify_kubeconfig
from cnpj_intel.lab.config import (
    AIRFLOW_CHART_VERSION,
    KUBE_CONTEXT,
    LabError,
    LabPaths,
    assert_safe_local_tree,
    run_cmd,
)
from cnpj_intel.lab.secrets import (
    apply_k8s_secret,
    build_airflow_secrets,
    build_warehouse_secrets,
    ensure_local_secrets,
)

VALID_MODULES: tuple[str, ...] = ("warehouse", "airflow", "fundamentals")
CORE_MODULES: tuple[str, ...] = ("warehouse", "airflow")


def _cmd_err(exc: subprocess.CalledProcessError, action: str) -> LabError:
    detail = (exc.stderr or exc.stdout or str(exc)).strip()
    return LabError(f"{action} failed (exit {exc.returncode}): {detail}")


def _helm_env(paths: LabPaths) -> dict[str, str]:
    assert_safe_local_tree(paths, paths.helm_config, paths.helm_cache, paths.helm_data)
    for directory in (paths.helm_config, paths.helm_cache, paths.helm_data):
        directory.mkdir(parents=True, exist_ok=True)
    return {
        "HELM_CONFIG_HOME": str(paths.helm_config),
        "HELM_CACHE_HOME": str(paths.helm_cache),
        "HELM_DATA_HOME": str(paths.helm_data),
    }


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


def _ensure_namespace(
    paths: LabPaths,
    namespace: str,
    *,
    extra_labels: Mapping[str, str] | None = None,
) -> None:
    labels: dict[str, str] = {
        "app.kubernetes.io/part-of": "cnpj-intel",
        "app.kubernetes.io/owner": "cnpj-intel",
    }
    if extra_labels:
        labels.update(extra_labels)
    manifest = {
        "apiVersion": "v1",
        "kind": "Namespace",
        "metadata": {"name": namespace, "labels": labels},
    }
    _kubectl(paths, ["apply", "--server-side", "-f", "-"], input_text=yaml.safe_dump(manifest))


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


def deploy_airflow(
    paths: LabPaths,
    secrets: Mapping[str, str],
    image_tag: str,
    git_bundle: bool = False,
) -> None:
    """Deploy Apache Airflow 3.4.0 via Helm into namespace `airflow`."""
    _ensure_namespace(paths, "airflow")
    for name, data in build_airflow_secrets(secrets).items():
        apply_k8s_secret(paths.kubeconfig, KUBE_CONTEXT, "airflow", name, data)

    # Job.spec.template é imutável: remove o Job de migração da release anterior
    # para evitar "field is immutable" quando a tag da imagem muda entre upgrades.
    _kubectl(
        paths,
        [
            "-n",
            "airflow",
            "delete",
            "job",
            "airflow-run-airflow-migrations",
            "--ignore-not-found",
        ],
    )

    helm_env = _helm_env(paths)
    try:
        run_cmd(
            [
                "helm",
                "repo",
                "add",
                "apache-airflow",
                "https://airflow.apache.org",
                "--force-update",
            ],
            env=helm_env,
            timeout=120,
        )
        cmd = [
            "helm",
            "upgrade",
            "--install",
            "airflow",
            "apache-airflow/airflow",
            "--version",
            AIRFLOW_CHART_VERSION,
            "--namespace",
            "airflow",
            "--kubeconfig",
            str(paths.kubeconfig),
            "--kube-context",
            KUBE_CONTEXT,
            "--values",
            str(paths.root / "infra/airflow/values.yaml"),
        ]
        if git_bundle:
            cmd.extend(["--values", str(paths.root / "infra/airflow/values-git-bundle.yaml")])
        cmd.extend(
            [
                "--set",
                f"defaultAirflowTag={image_tag}",
                "--set",
                f"images.airflow.tag={image_tag}",
                "--set",
                f"images.pod_template.tag={image_tag}",
                "--hide-notes",
                "--wait",
                "--wait-for-jobs",
                "--timeout",
                "10m",
            ]
        )
        run_cmd(cmd, env=helm_env, capture=False, timeout=660)
    except subprocess.CalledProcessError as exc:
        raise _cmd_err(exc, "helm upgrade airflow") from exc

    for dep in (
        "deployment/airflow-api-server",
        "deployment/airflow-scheduler",
        "deployment/airflow-dag-processor",
        "deployment/airflow-triggerer",
    ):
        _rollout_status(paths, "airflow", dep)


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


def _resolve_existing_airflow_tag(paths: LabPaths) -> str:
    proc = run_cmd(
        [
            "helm",
            "get",
            "values",
            "airflow",
            "-n",
            "airflow",
            "--kubeconfig",
            str(paths.kubeconfig),
            "--kube-context",
            KUBE_CONTEXT,
            "-o",
            "json",
        ],
        env=_helm_env(paths),
        check=False,
        timeout=30,
    )
    if proc.returncode == 0 and proc.stdout:
        try:
            values = json.loads(proc.stdout)
            tag = (values.get("images") or {}).get("airflow", {}).get("tag")
            if isinstance(tag, str) and tag:
                return tag
        except json.JSONDecodeError:
            pass
    sha_proc = run_cmd(["git", "-C", str(paths.root), "rev-parse", "--short", "HEAD"], check=False)
    if sha_proc.returncode == 0 and sha_proc.stdout.strip():
        return sha_proc.stdout.strip()
    return "latest"


def deploy_modules(
    paths: LabPaths,
    modules: str | Sequence[str],
    *,
    git_bundle: bool = False,
    skip_build: bool = False,
) -> list[str]:
    """Deploy selected lab modules in canonical order."""
    ordered = resolve_modules(modules)
    verify_kubeconfig(paths.kubeconfig)
    secrets = ensure_local_secrets(paths.secrets_dir)

    image_tag = "latest"
    if "airflow" in ordered:
        image_tag = (
            _resolve_existing_airflow_tag(paths) if skip_build else build_and_push_image(paths.root)
        )
        if git_bundle:
            sync_git_bundle(paths.root, paths.git_origin_repo)

    for module in ordered:
        if module == "warehouse":
            deploy_warehouse(paths, secrets)
        elif module == "airflow":
            deploy_airflow(paths, secrets, image_tag, git_bundle=git_bundle)
        elif module == "fundamentals":
            deploy_fundamentals(paths, secrets)
    return ordered
