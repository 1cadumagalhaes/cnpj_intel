"""Exposição do lab na tailnet via `tailscale serve` (HTTPS por porta, idempotente)."""

from __future__ import annotations

import json
from collections.abc import Sequence

from cnpj_intel.lab.config import LabError, run_cmd

# Portas locais publicadas por módulo (espelham infra/k3d/cluster.yaml).
MODULE_PORTS: dict[str, tuple[int, ...]] = {
    "warehouse": (18081,),
    "airflow": (18080,),
    "observability": (13000, 19090),
    "argo": (18443, 12746),
}

PORT_LABELS: dict[int, str] = {
    18080: "Airflow UI / API",
    18081: "WhoDB",
    13000: "Grafana",
    19090: "Prometheus",
    18443: "Argo CD UI",
    12746: "Argo Workflows UI",
}


def ports_for_modules(modules: Sequence[str]) -> list[int]:
    """Return the tailnet-served local ports for the given lab modules, in request order."""
    ports: list[int] = []
    for module in modules:
        for port in MODULE_PORTS.get(module, ()):
            if port not in ports:
                ports.append(port)
    if not ports:
        raise LabError(
            "Nenhum módulo selecionado publica porta na tailnet; "
            "use --modules airflow,warehouse,observability"
        )
    return ports


def _status_json() -> dict[str, object]:
    result = run_cmd(["tailscale", "status", "--json"], timeout=20)
    try:
        payload = json.loads(result.stdout or "{}")
    except json.JSONDecodeError as exc:
        raise LabError("Saída inesperada de `tailscale status --json`") from exc
    if not isinstance(payload, dict):
        raise LabError("Saída inesperada de `tailscale status --json`")
    return payload


def tailnet_dns_name() -> str:
    """Return this node's MagicDNS name without the trailing dot."""
    payload = _status_json()
    backend = payload.get("BackendState")
    if backend != "Running":
        raise LabError(
            f"Tailscale não está conectado (BackendState={backend!r}); rode `tailscale up` primeiro"
        )
    self_node = payload.get("Self")
    dns_name = self_node.get("DNSName") if isinstance(self_node, dict) else None
    if not dns_name:
        raise LabError(
            "Nó sem DNSName: habilite MagicDNS e HTTPS certificates no admin do Tailscale"
        )
    return str(dns_name).rstrip(".")


def tailnet_urls(ports: Sequence[int], dns_name: str) -> list[tuple[str, str]]:
    """Map each served port to its labelled tailnet URL."""
    return [
        (PORT_LABELS.get(port, f"porta {port}"), f"https://{dns_name}:{port}") for port in ports
    ]


def enable_serve(ports: Sequence[int]) -> None:
    """Publish each local port over HTTPS on the tailnet (idempotent)."""
    for port in ports:
        run_cmd(
            [
                "tailscale",
                "serve",
                "--bg",
                "--yes",
                f"--https={port}",
                f"http://127.0.0.1:{port}",
            ],
            timeout=60,
        )


def disable_serve(ports: Sequence[int]) -> None:
    """Remove the HTTPS mapping of each port from the tailnet serve config."""
    for port in ports:
        run_cmd(["tailscale", "serve", f"--https={port}", "off"], check=False, timeout=30)
