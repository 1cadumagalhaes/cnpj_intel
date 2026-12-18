"""Local Kubernetes and Airflow lab CLI."""

from cnpj_intel.lab.config import (
    AIRFLOW_CHART_VERSION,
    ARGOCD_SHA256,
    ARGOCD_VERSION,
    CLUSTER_NAME,
    GRAFANA_CHART_VERSION,
    IMAGE_NAME,
    KEDA_CHART_VERSION,
    KUBE_CONTEXT,
    REGISTRY_HOST,
    REGISTRY_PORT,
    WORKFLOWS_VERSION,
    LabError,
    LabPaths,
)

__all__ = [
    "AIRFLOW_CHART_VERSION",
    "ARGOCD_SHA256",
    "ARGOCD_VERSION",
    "CLUSTER_NAME",
    "GRAFANA_CHART_VERSION",
    "IMAGE_NAME",
    "KEDA_CHART_VERSION",
    "KUBE_CONTEXT",
    "LabError",
    "LabPaths",
    "REGISTRY_HOST",
    "REGISTRY_PORT",
    "WORKFLOWS_VERSION",
]
