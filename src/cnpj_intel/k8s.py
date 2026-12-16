"""KubernetesExecutor resource profiles and Cosmos dbt executor_config helpers."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from kubernetes.client import models as k8s

if TYPE_CHECKING:
    from cosmos import ExecutionConfig


def _pod_override(
    *,
    cpu_request: str,
    memory_request: str,
    cpu_limit: str,
    memory_limit: str,
) -> dict[str, k8s.V1Pod]:
    return {
        "pod_override": k8s.V1Pod(
            spec=k8s.V1PodSpec(
                containers=[
                    k8s.V1Container(
                        name="base",
                        resources=k8s.V1ResourceRequirements(
                            requests={"cpu": cpu_request, "memory": memory_request},
                            limits={"cpu": cpu_limit, "memory": memory_limit},
                        ),
                    )
                ]
            )
        )
    }


LIGHT: dict[str, k8s.V1Pod] = _pod_override(
    cpu_request="100m",
    memory_request="256Mi",
    cpu_limit="500m",
    memory_limit="512Mi",
)

MEDIUM: dict[str, k8s.V1Pod] = _pod_override(
    cpu_request="250m",
    memory_request="512Mi",
    cpu_limit="1",
    memory_limit="1Gi",
)

HEAVY: dict[str, k8s.V1Pod] = _pod_override(
    cpu_request="500m",
    memory_request="1Gi",
    cpu_limit="2",
    memory_limit="2Gi",
)


def dbt_executor_config(execution_config: ExecutionConfig) -> dict[str, Any]:
    """Return Airflow KubernetesExecutor pod_override appropriate for the Cosmos execution mode."""
    from cosmos import ExecutionMode

    watcher_modes = {
        mode
        for attr in ("WATCHER", "WATCHER_KUBERNETES", "WATCHER_GCP_GKE")
        if (mode := getattr(ExecutionMode, attr, None)) is not None
    }
    if execution_config.execution_mode in watcher_modes:
        return LIGHT
    return MEDIUM
