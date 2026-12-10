"""Local Kubernetes and Airflow lab CLI."""

from cnpj_intel.lab.config import (
    AIRFLOW_CHART_VERSION,
    CLUSTER_NAME,
    IMAGE_NAME,
    KUBE_CONTEXT,
    REGISTRY_HOST,
    REGISTRY_PORT,
    LabError,
    LabPaths,
)

__all__ = [
    "AIRFLOW_CHART_VERSION",
    "CLUSTER_NAME",
    "IMAGE_NAME",
    "KUBE_CONTEXT",
    "LabError",
    "LabPaths",
    "REGISTRY_HOST",
    "REGISTRY_PORT",
]
