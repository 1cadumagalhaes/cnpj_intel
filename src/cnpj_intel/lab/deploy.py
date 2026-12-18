"""Module deployments (warehouse, airflow, fundamentals, keda, observability, argo)."""

from __future__ import annotations

import hashlib
import json
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path

import httpx
import yaml

from cnpj_intel.lab.cluster import build_and_push_image, sync_git_bundle, verify_kubeconfig
from cnpj_intel.lab.config import (
    AIRFLOW_CHART_VERSION,
    ARGOCD_SHA256,
    ARGOCD_VERSION,
    GRAFANA_CHART_VERSION,
    KEDA_CHART_VERSION,
    KUBE_CONTEXT,
    WORKFLOWS_VERSION,
    LabError,
    LabPaths,
    assert_no_symlinks,
    assert_safe_local_tree,
    run_cmd,
)
from cnpj_intel.lab.secrets import (
    apply_k8s_secret,
    build_airflow_secrets,
    build_postgres_exporter_secret,
    build_warehouse_secrets,
    ensure_local_secrets,
)

VALID_MODULES: tuple[str, ...] = (
    "warehouse",
    "airflow",
    "fundamentals",
    "keda",
    "observability",
    "argo",
)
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


def deploy_keda(paths: LabPaths, secrets: Mapping[str, str]) -> None:
    """Install KEDA 2.17.2 and apply PostgreSQL scaler workloads in `cnpj-intel`."""
    _ensure_namespace(
        paths,
        "cnpj-intel",
        extra_labels={"pod-security.kubernetes.io/enforce": "restricted"},
    )
    helm_env = _helm_env(paths)
    try:
        run_cmd(
            [
                "helm",
                "repo",
                "add",
                "kedacore",
                "https://kedacore.github.io/charts",
                "--force-update",
            ],
            env=helm_env,
            timeout=120,
        )
        run_cmd(
            [
                "helm",
                "upgrade",
                "--install",
                "keda",
                "kedacore/keda",
                "--version",
                KEDA_CHART_VERSION,
                "--namespace",
                "keda",
                "--create-namespace",
                "--kubeconfig",
                str(paths.kubeconfig),
                "--kube-context",
                KUBE_CONTEXT,
                "--values",
                str(paths.root / "infra/keda/values.yaml"),
                "--hide-notes",
                "--wait",
                "--timeout",
                "5m",
            ],
            env=helm_env,
            capture=False,
            timeout=360,
        )
    except subprocess.CalledProcessError as exc:
        raise _cmd_err(exc, "helm upgrade keda") from exc

    _rollout_status(paths, "keda", "deployment/keda-operator")
    apply_k8s_secret(
        paths.kubeconfig,
        KUBE_CONTEXT,
        "cnpj-intel",
        "keda-queue-db",
        {"password": secrets["keda-db-password"]},
    )
    _kubectl(paths, ["apply", "-f", str(paths.root / "infra/keda/workloads.yaml")])


def deploy_observability(paths: LabPaths, secrets: Mapping[str, str]) -> None:
    """Deploy Prometheus, kube-state-metrics, postgres-exporter, dashboards, and Grafana 8.11.3."""
    _kubectl(paths, ["apply", "-f", str(paths.root / "infra/observability/prometheus.yaml")])
    apply_k8s_secret(
        paths.kubeconfig,
        KUBE_CONTEXT,
        "monitoring",
        "postgres-exporter-auth",
        build_postgres_exporter_secret(secrets),
    )
    for manifest in ("kube-state-metrics.yaml", "postgres-exporter.yaml", "dashboards.yaml"):
        _kubectl(paths, ["apply", "-f", str(paths.root / "infra/observability" / manifest)])
    _kubectl(paths, ["-n", "monitoring", "rollout", "restart", "deployment/prometheus"])
    apply_k8s_secret(
        paths.kubeconfig,
        KUBE_CONTEXT,
        "monitoring",
        "grafana-admin-auth",
        {"admin-user": "admin", "admin-password": secrets["grafana-admin-password"]},
    )
    helm_env = _helm_env(paths)
    try:
        run_cmd(
            [
                "helm",
                "repo",
                "add",
                "grafana",
                "https://grafana.github.io/helm-charts",
                "--force-update",
            ],
            env=helm_env,
            timeout=120,
        )
        run_cmd(
            [
                "helm",
                "upgrade",
                "--install",
                "grafana",
                "grafana/grafana",
                "--version",
                GRAFANA_CHART_VERSION,
                "--namespace",
                "monitoring",
                "--kubeconfig",
                str(paths.kubeconfig),
                "--kube-context",
                KUBE_CONTEXT,
                "--values",
                str(paths.root / "infra/observability/grafana-values.yaml"),
                "--hide-notes",
                "--wait",
                "--timeout",
                "5m",
            ],
            env=helm_env,
            capture=False,
            timeout=360,
        )
    except subprocess.CalledProcessError as exc:
        raise _cmd_err(exc, "helm upgrade grafana") from exc

    _rollout_status(paths, "monitoring", "deployment/prometheus")
    _rollout_status(paths, "monitoring", "deployment/kube-state-metrics")
    _rollout_status(paths, "monitoring", "deployment/postgres-exporter")
    _rollout_status(paths, "monitoring", "deployment/grafana")


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _fetch_argocd_manifest(paths: LabPaths) -> Path:
    manifest_path = paths.argo_cache / f"argocd-{ARGOCD_VERSION}-install.yaml"
    assert_no_symlinks(manifest_path)
    if manifest_path.is_file() and _sha256_file(manifest_path) == ARGOCD_SHA256:
        return manifest_path

    url = f"https://raw.githubusercontent.com/argoproj/argo-cd/{ARGOCD_VERSION}/manifests/install.yaml"
    try:
        with httpx.Client(timeout=60.0, follow_redirects=True) as client:
            response = client.get(url)
            response.raise_for_status()
            payload = response.content
    except httpx.HTTPError as exc:
        raise LabError(f"Failed to download Argo CD {ARGOCD_VERSION} manifest: {exc}") from exc

    actual_sha = hashlib.sha256(payload).hexdigest()
    if actual_sha != ARGOCD_SHA256:
        raise LabError(
            f"Argo CD {ARGOCD_VERSION} manifest SHA-256 mismatch: "
            f"expected {ARGOCD_SHA256}, got {actual_sha}"
        )
    manifest_path.write_bytes(payload)
    return manifest_path


def _ensure_platform_secrets(paths: LabPaths, secrets: Mapping[str, str]) -> None:
    """Ensure platform namespaces and the declarative Secrets owned by the GitOps apps."""
    for namespace in ("data", "airflow", "monitoring"):
        _ensure_namespace(paths, namespace)
    for name, data in build_warehouse_secrets(secrets).items():
        apply_k8s_secret(paths.kubeconfig, KUBE_CONTEXT, "data", name, data)
    for name, data in build_airflow_secrets(secrets).items():
        apply_k8s_secret(paths.kubeconfig, KUBE_CONTEXT, "airflow", name, data)
    apply_k8s_secret(
        paths.kubeconfig,
        KUBE_CONTEXT,
        "monitoring",
        "grafana-admin-auth",
        {"admin-user": "admin", "admin-password": secrets["grafana-admin-password"]},
    )
    apply_k8s_secret(
        paths.kubeconfig,
        KUBE_CONTEXT,
        "monitoring",
        "postgres-exporter-auth",
        build_postgres_exporter_secret(secrets),
    )


def deploy_argo(paths: LabPaths, secrets: Mapping[str, str] | None = None) -> None:
    """Install Argo CD v3.6.4 + Argo Workflows v4.1.7, expose UIs 18443/12746, apply GitOps root."""
    assert_safe_local_tree(paths, paths.argo_cache)
    paths.argo_cache.mkdir(parents=True, exist_ok=True)

    if secrets is not None:
        _ensure_platform_secrets(paths, secrets)

    argocd_manifest = _fetch_argocd_manifest(paths)
    workflows_manifest = paths.argo_cache / f"workflows-{WORKFLOWS_VERSION}-namespace-install.yaml"
    assert_no_symlinks(workflows_manifest)

    rendered = _kubectl(
        paths, ["kustomize", str(paths.root / "infra/argo/workflows-install")], timeout=120
    ).stdout
    workflows_manifest.write_text(rendered, encoding="utf-8")

    _ensure_namespace(paths, "argocd")
    _ensure_namespace(paths, "argo")
    _kubectl(
        paths,
        ["apply", "--server-side", "--force-conflicts", "-n", "argocd", "-f", str(argocd_manifest)],
        timeout=180,
    )
    # A espera precisa vir antes de aplicar a UI e de reiniciar o argocd-server:
    # com dois pods subindo em paralelo, argocd-server e argocd-secret disputam a
    # inicialização e a senha bcrypt de admin diverge do initial-admin-secret.
    _kubectl(
        paths,
        [
            "wait",
            "--for=condition=Available",
            "deployment",
            "--all",
            "-n",
            "argocd",
            "--timeout=5m",
        ],
        timeout=310,
    )
    _rollout_status(paths, "argocd", "deployment/argocd-server")
    _rollout_status(paths, "argocd", "statefulset/argocd-application-controller")
    _kubectl(
        paths,
        [
            "apply",
            "--server-side",
            "--force-conflicts",
            "-f",
            str(paths.root / "infra/argo/argocd-ui.yaml"),
        ],
    )
    _kubectl(paths, ["-n", "argocd", "rollout", "restart", "deployment/argocd-server"])
    _rollout_status(paths, "argocd", "deployment/argocd-server")
    _kubectl(
        paths,
        [
            "apply",
            "--server-side",
            "--force-conflicts",
            "-n",
            "argo",
            "-f",
            str(workflows_manifest),
        ],
        timeout=180,
    )
    _kubectl(paths, ["apply", "-f", str(paths.root / "infra/argo/executor-rbac.yaml")])
    _kubectl(
        paths,
        [
            "apply",
            "--server-side",
            "--force-conflicts",
            "-f",
            str(paths.root / "infra/argo/argo-workflows-ui.yaml"),
        ],
    )
    _kubectl(
        paths,
        ["wait", "--for=condition=Available", "deployment", "--all", "-n", "argo", "--timeout=5m"],
        timeout=310,
    )
    _rollout_status(paths, "argo", "deployment/argo-server")
    _kubectl(paths, ["apply", "-f", str(paths.root / "infra/argo/root-app.yaml")])


def resolve_modules(raw_modules: str | Sequence[str]) -> list[str]:
    """Expand 'core'/'all' aliases and return selected modules in dependency order."""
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
        elif mod == "all":
            expanded.update(VALID_MODULES)
        elif mod in VALID_MODULES:
            expanded.add(mod)
        else:
            raise LabError(
                f"Unknown module {mod!r}; valid modules: core, all, {', '.join(VALID_MODULES)}"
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
        elif module == "keda":
            deploy_keda(paths, secrets)
        elif module == "observability":
            deploy_observability(paths, secrets)
        elif module == "argo":
            deploy_argo(paths, secrets)
    return ordered
