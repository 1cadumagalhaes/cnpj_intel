"""Local Kubernetes and Postgres lab CLI."""

from cnpj_intel.lab.config import (
    CLUSTER_NAME,
    KUBE_CONTEXT,
    REGISTRY_HOST,
    REGISTRY_PORT,
    LabError,
    LabPaths,
)

__all__ = [
    "CLUSTER_NAME",
    "KUBE_CONTEXT",
    "LabError",
    "LabPaths",
    "REGISTRY_HOST",
    "REGISTRY_PORT",
]
