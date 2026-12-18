"""Contract tests for Kubernetes and Airflow observability manifests and dashboards."""

from __future__ import annotations

import json
import re
from functools import cache
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
OBS_DIR = REPO_ROOT / "infra" / "observability"
PROMETHEUS_YAML = OBS_DIR / "prometheus.yaml"
KSM_YAML = OBS_DIR / "kube-state-metrics.yaml"
POSTGRES_EXPORTER_YAML = OBS_DIR / "postgres-exporter.yaml"
DASHBOARDS_YAML = OBS_DIR / "dashboards.yaml"
GRAFANA_VALUES_YAML = OBS_DIR / "grafana-values.yaml"
CI_YAML = REPO_ROOT / ".github" / "workflows" / "ci.yml"


@cache
def _load_docs(path: Path) -> tuple[dict[str, Any], ...]:
    docs = yaml.safe_load_all(path.read_text(encoding="utf-8"))
    return tuple(doc for doc in docs if isinstance(doc, dict))


def _find(docs: tuple[dict[str, Any], ...], *, kind: str, name: str) -> dict[str, Any]:
    matches = [
        doc
        for doc in docs
        if doc.get("kind") == kind and doc.get("metadata", {}).get("name") == name
    ]
    assert len(matches) == 1, f"expected 1 {kind}/{name}, found {len(matches)}"
    return matches[0]


def _load_dashboard(config_map: dict[str, Any], key: str) -> dict[str, Any]:
    raw = config_map["data"][key]
    assert isinstance(raw, str)
    parsed = json.loads(raw)
    assert isinstance(parsed, dict)
    return parsed


def test_kube_state_metrics_manifest_and_pss_restricted() -> None:
    docs = _load_docs(KSM_YAML)
    expected_labels = {
        "app.kubernetes.io/name": "kube-state-metrics",
        "app.kubernetes.io/part-of": "cnpj-intel",
        "app.kubernetes.io/owner": "cnpj-intel",
    }

    sa = _find(docs, kind="ServiceAccount", name="kube-state-metrics")
    assert sa["metadata"]["namespace"] == "monitoring"
    for key, value in expected_labels.items():
        assert sa["metadata"]["labels"][key] == value

    role = _find(docs, kind="ClusterRole", name="kube-state-metrics")
    rules = {
        (tuple(r["apiGroups"]), tuple(r["resources"]), tuple(r["verbs"])) for r in role["rules"]
    }
    assert rules == {
        (
            ("",),
            ("nodes", "pods", "namespaces", "resourcequotas", "persistentvolumeclaims"),
            ("get", "list", "watch"),
        ),
        (("apps",), ("deployments", "replicasets"), ("get", "list", "watch")),
        (("batch",), ("jobs",), ("get", "list", "watch")),
    }

    binding = _find(docs, kind="ClusterRoleBinding", name="kube-state-metrics")
    assert binding["roleRef"] == {
        "apiGroup": "rbac.authorization.k8s.io",
        "kind": "ClusterRole",
        "name": "kube-state-metrics",
    }
    assert binding["subjects"] == [
        {"kind": "ServiceAccount", "name": "kube-state-metrics", "namespace": "monitoring"}
    ]

    svc = _find(docs, kind="Service", name="kube-state-metrics")
    assert svc["metadata"]["namespace"] == "monitoring"
    assert svc["spec"]["type"] == "ClusterIP"
    assert svc["spec"]["selector"] == {"app": "kube-state-metrics"}
    ports = {p["name"]: p["port"] for p in svc["spec"]["ports"]}
    assert ports == {"http-metrics": 8080, "telemetry": 8081}

    dep = _find(docs, kind="Deployment", name="kube-state-metrics")
    assert dep["metadata"]["namespace"] == "monitoring"
    assert dep["spec"]["replicas"] == 1
    pod_spec = dep["spec"]["template"]["spec"]
    assert pod_spec["serviceAccountName"] == "kube-state-metrics"
    assert pod_spec["automountServiceAccountToken"] is True
    assert pod_spec["securityContext"] == {
        "runAsNonRoot": True,
        "runAsUser": 65534,
        "runAsGroup": 65534,
        "fsGroup": 65534,
        "seccompProfile": {"type": "RuntimeDefault"},
    }

    container = pod_spec["containers"][0]
    assert "@sha256:" in container["image"]
    assert container["image"].startswith(
        "registry.k8s.io/kube-state-metrics/kube-state-metrics:v2.18.0@sha256:"
    )
    assert container["args"] == [
        "--resources=nodes,pods,deployments,replicasets,jobs,namespaces,resourcequotas,persistentvolumeclaims"
    ]
    assert container["securityContext"] == {
        "allowPrivilegeEscalation": False,
        "readOnlyRootFilesystem": True,
        "capabilities": {"drop": ["ALL"]},
    }
    assert container["startupProbe"]["httpGet"] == {"path": "/livez", "port": "http-metrics"}
    assert container["livenessProbe"]["httpGet"] == {"path": "/livez", "port": "http-metrics"}
    assert container["readinessProbe"]["httpGet"] == {"path": "/readyz", "port": "telemetry"}
    assert container["resources"] == {
        "requests": {"cpu": "25m", "memory": "64Mi"},
        "limits": {"cpu": "250m", "memory": "192Mi"},
    }


def test_postgres_exporter_manifest_and_pss_restricted() -> None:
    docs = _load_docs(POSTGRES_EXPORTER_YAML)
    expected_labels = {
        "app.kubernetes.io/name": "postgres-exporter",
        "app.kubernetes.io/part-of": "cnpj-intel",
        "app.kubernetes.io/owner": "cnpj-intel",
    }

    svc = _find(docs, kind="Service", name="postgres-exporter")
    assert svc["metadata"]["namespace"] == "monitoring"
    for key, value in expected_labels.items():
        assert svc["metadata"]["labels"][key] == value
    assert svc["spec"]["type"] == "ClusterIP"
    assert svc["spec"]["selector"] == {"app": "postgres-exporter"}
    ports = {p["name"]: p["port"] for p in svc["spec"]["ports"]}
    assert ports == {"http-metrics": 9187}

    dep = _find(docs, kind="Deployment", name="postgres-exporter")
    assert dep["metadata"]["namespace"] == "monitoring"
    assert dep["spec"]["replicas"] == 1
    pod_spec = dep["spec"]["template"]["spec"]
    assert pod_spec["automountServiceAccountToken"] is False
    assert "serviceAccountName" not in pod_spec
    assert pod_spec["securityContext"] == {
        "runAsNonRoot": True,
        "runAsUser": 65534,
        "runAsGroup": 65534,
        "fsGroup": 65534,
        "seccompProfile": {"type": "RuntimeDefault"},
    }

    container = pod_spec["containers"][0]
    assert container["image"] == (
        "quay.io/prometheuscommunity/postgres-exporter:v0.17.1"
        "@sha256:38606faa38c54787525fb0ff2fd6b41b4cfb75d455c1df294927c5f611699b17"
    )
    assert container["env"] == [
        {
            "name": "DATA_SOURCE_NAME",
            "valueFrom": {"secretKeyRef": {"name": "postgres-exporter-auth", "key": "dsn"}},
        }
    ]
    assert container["ports"] == [{"name": "http-metrics", "containerPort": 9187}]
    for probe in ("startupProbe", "livenessProbe", "readinessProbe"):
        assert container[probe]["httpGet"] == {"path": "/", "port": "http-metrics"}
    assert container["resources"] == {
        "requests": {"cpu": "25m", "memory": "32Mi"},
        "limits": {"cpu": "200m", "memory": "128Mi"},
    }
    assert container["securityContext"] == {
        "allowPrivilegeEscalation": False,
        "readOnlyRootFilesystem": True,
        "capabilities": {"drop": ["ALL"]},
    }


def test_prometheus_rbac_scrapes_and_alerts() -> None:
    docs = _load_docs(PROMETHEUS_YAML)

    _find(docs, kind="Namespace", name="monitoring")
    _find(docs, kind="ResourceQuota", name="monitoring-budget")
    _find(docs, kind="LimitRange", name="monitoring-defaults")
    _find(docs, kind="ConfigMap", name="prometheus-datasource")
    _find(docs, kind="ConfigMap", name="cnpj-demo-dashboard")

    sa = _find(docs, kind="ServiceAccount", name="prometheus")
    assert sa["metadata"]["namespace"] == "monitoring"

    role = _find(docs, kind="ClusterRole", name="prometheus-k8s-reader")
    assert role["rules"] == [
        {
            "apiGroups": [""],
            "resources": ["nodes", "nodes/metrics", "nodes/proxy"],
            "verbs": ["get", "list", "watch"],
        }
    ]

    binding = _find(docs, kind="ClusterRoleBinding", name="prometheus-k8s-reader")
    assert binding["roleRef"]["name"] == "prometheus-k8s-reader"
    assert binding["subjects"] == [
        {"kind": "ServiceAccount", "name": "prometheus", "namespace": "monitoring"}
    ]

    dep = _find(docs, kind="Deployment", name="prometheus")
    pod_spec = dep["spec"]["template"]["spec"]
    assert pod_spec["serviceAccountName"] == "prometheus"
    assert pod_spec["automountServiceAccountToken"] is True

    prom_cm = _find(docs, kind="ConfigMap", name="prometheus-config")
    prom_cfg = yaml.safe_load(prom_cm["data"]["prometheus.yml"])
    jobs = {job["job_name"]: job for job in prom_cfg["scrape_configs"]}
    assert set(jobs) == {
        "prometheus",
        "airflow-statsd",
        "kube-state-metrics",
        "postgres-exporter",
        "kubernetes-kubelet-resource",
    }
    assert jobs["kube-state-metrics"]["static_configs"] == [
        {"targets": ["kube-state-metrics.monitoring.svc:8080"]}
    ]
    assert jobs["postgres-exporter"]["static_configs"] == [
        {"targets": ["postgres-exporter.monitoring.svc:9187"]}
    ]

    kubelet_job = jobs["kubernetes-kubelet-resource"]
    assert kubelet_job["scheme"] == "https"
    assert kubelet_job["tls_config"]["ca_file"] == (
        "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
    )
    assert kubelet_job["authorization"]["credentials_file"] == (
        "/var/run/secrets/kubernetes.io/serviceaccount/token"
    )
    assert kubelet_job["kubernetes_sd_configs"] == [{"role": "node"}]
    assert len(kubelet_job["relabel_configs"]) == 3

    rules_cfg = yaml.safe_load(prom_cm["data"]["rules.yml"])
    groups = {g["name"]: g["rules"] for g in rules_cfg["groups"]}
    assert "cnpj-demo" in groups
    assert {r["alert"] for r in groups["cnpj-demo"]} == {
        "CnpjMartEstabelecimentosAtivos",
        "CnpjDemoVolumeAcimaDoLimiar",
        "AirflowStatsdTargetDown",
    }
    assert "cnpj-platform" in groups
    platform_rules = {r["alert"]: r for r in groups["cnpj-platform"]}
    assert set(platform_rules) == {
        "AirflowDagImportErrors",
        "KubernetesContainerOomKilled",
        "PostgresExporterDown",
        "PostgresConnectionsHigh",
    }
    assert platform_rules["AirflowDagImportErrors"]["labels"]["severity"] == "critical"
    assert (
        "airflow-health" in platform_rules["AirflowDagImportErrors"]["annotations"]["dashboard_url"]
    )
    assert platform_rules["KubernetesContainerOomKilled"]["labels"]["severity"] == "warning"
    assert (
        "kubernetes-health"
        in platform_rules["KubernetesContainerOomKilled"]["annotations"]["dashboard_url"]
    )
    exporter_down = platform_rules["PostgresExporterDown"]
    assert exporter_down["expr"] == 'up{job="postgres-exporter"} == 0 or pg_up == 0'
    assert exporter_down["for"] == "1m"
    assert exporter_down["labels"]["severity"] == "critical"
    assert exporter_down["annotations"]["dashboard_url"] == (
        "http://127.0.0.1:13000/d/postgres-health/postgresql-saude-and-warehouse"
    )
    connections_high = platform_rules["PostgresConnectionsHigh"]
    assert connections_high["expr"] == (
        "sum(pg_stat_database_numbackends) / max(pg_settings_max_connections) > 0.8"
    )
    assert connections_high["for"] == "2m"
    assert connections_high["labels"]["severity"] == "warning"
    assert connections_high["annotations"]["dashboard_url"] == (
        "http://127.0.0.1:13000/d/postgres-health/postgresql-saude-and-warehouse"
    )
    for rule in platform_rules.values():
        assert rule["annotations"]["runbook_url"].endswith("GUIA.md#observabilidade")


def test_dashboards_are_valid_json_and_bound_to_prometheus() -> None:
    prom_docs = _load_docs(PROMETHEUS_YAML)
    cnpj_cm = _find(prom_docs, kind="ConfigMap", name="cnpj-demo-dashboard")
    cnpj_dash = _load_dashboard(cnpj_cm, "cnpj-demo.json")
    assert cnpj_dash["uid"] == "cnpj-demo"
    assert len(cnpj_dash["panels"]) == 3
    for panel in cnpj_dash["panels"]:
        assert panel["datasource"] == {"type": "prometheus", "uid": "prometheus"}
        assert panel["targets"], f"panel {panel['title']} has no targets"
        for target in panel["targets"]:
            assert target["expr"].strip()

    dash_docs = _load_docs(DASHBOARDS_YAML)
    airflow_cm = _find(dash_docs, kind="ConfigMap", name="airflow-health-dashboard")
    k8s_cm = _find(dash_docs, kind="ConfigMap", name="kubernetes-health-dashboard")
    pg_cm = _find(dash_docs, kind="ConfigMap", name="postgres-health-dashboard")

    for cm in (cnpj_cm, airflow_cm, k8s_cm, pg_cm):
        assert cm["metadata"]["namespace"] == "monitoring"
        assert cm["metadata"]["labels"]["grafana_dashboard"] == "1"
        assert cm["metadata"]["labels"]["app.kubernetes.io/part-of"] == "cnpj-intel"
        assert cm["metadata"]["labels"]["app.kubernetes.io/owner"] == "cnpj-intel"

    airflow_dash = _load_dashboard(airflow_cm, "airflow-health.json")
    assert airflow_dash["uid"] == "airflow-health"

    k8s_dash = _load_dashboard(k8s_cm, "kubernetes-health.json")
    assert k8s_dash["uid"] == "kubernetes-health"

    pg_dash = _load_dashboard(pg_cm, "postgres-health.json")
    assert pg_dash["uid"] == "postgres-health"
    assert pg_dash["title"] == "PostgreSQL — Saúde & Warehouse"
    assert pg_dash["version"] == 1
    assert pg_dash["tags"] == ["postgres", "postgresql", "cnpj-intel", "use", "saude"]

    expected_datasource = {"type": "prometheus", "uid": "${datasource}"}

    for dash in (airflow_dash, k8s_dash, pg_dash):
        assert dash["schemaVersion"] == 39
        assert dash["graphTooltip"] == 1
        assert dash["editable"] is False
        assert dash["refresh"] == "30s"
        assert dash["time"] == {"from": "now-30m", "to": "now"}

        templating = dash["templating"]["list"]
        ds_vars = [v for v in templating if v.get("name") == "datasource"]
        assert len(ds_vars) == 1
        assert ds_vars[0]["type"] == "datasource"
        assert ds_vars[0]["query"] == "prometheus"

        link_urls = {link["url"] for link in dash["links"]}
        assert "/d/cnpj-demo" in link_urls
        assert "/d/airflow-health" in link_urls
        assert "/d/kubernetes-health" in link_urls
        assert "/d/postgres-health" in link_urls
        assert any(url.endswith("GUIA.md#observabilidade") for url in link_urls)

        rows = [p for p in dash["panels"] if p.get("type") == "row"]
        data_panels = [p for p in dash["panels"] if p.get("type") != "row"]
        assert len(rows) >= 4
        assert all("collapsed" in r for r in rows)
        assert len(data_panels) >= 11
        assert any(p["type"] == "bargauge" for p in data_panels)

        for panel in data_panels:
            assert panel["datasource"] == expected_datasource
            assert panel["targets"], f"panel {panel['title']} has no targets"
            if panel["type"] == "timeseries":
                assert panel["fieldConfig"]["defaults"]["custom"]["spanNulls"] is False
            if panel["type"] == "stat":
                assert panel["fieldConfig"]["defaults"]["noValue"] == "—"
                assert panel["options"]["textMode"] == "value"
            for target in panel["targets"]:
                assert target["datasource"] == expected_datasource
                expr = target["expr"].strip()
                assert expr
                assert "or vector(0)" not in expr
                assert not re.search(r"rate\([^)]*\[\d+[smhd]\]\)", expr), expr
                if "rate(" in expr:
                    assert "[$__rate_interval]" in expr

    k8s_templating = k8s_dash["templating"]["list"]
    ns_vars = [v for v in k8s_templating if v.get("name") == "namespace"]
    assert len(ns_vars) == 1
    ns_var = ns_vars[0]
    assert ns_var["type"] == "query"
    assert ns_var["datasource"] == expected_datasource
    assert ns_var["query"]["query"] == "label_values(kube_pod_info, namespace)"
    assert ns_var["multi"] is True
    assert ns_var["includeAll"] is True
    assert ns_var["allValue"] == ".*"

    k8s_data_panels = [p for p in k8s_dash["panels"] if p.get("type") != "row"]
    assert any(p["type"] == "table" for p in k8s_data_panels)
    k8s_exprs = [target["expr"] for panel in k8s_data_panels for target in panel["targets"]]
    assert sum("$namespace" in expr for expr in k8s_exprs) >= 6

    pg_templating = pg_dash["templating"]["list"]
    datname_vars = [v for v in pg_templating if v.get("name") == "datname"]
    assert len(datname_vars) == 1
    datname_var = datname_vars[0]
    assert datname_var["type"] == "query"
    assert datname_var["datasource"] == expected_datasource
    assert "template.*" in datname_var["query"]["query"]
    assert datname_var["multi"] is True
    assert datname_var["includeAll"] is True
    assert datname_var["allValue"] == ".*"

    pg_rows = [p for p in pg_dash["panels"] if p.get("type") == "row"]
    pg_data = [p for p in pg_dash["panels"] if p.get("type") != "row"]
    assert len(pg_rows) == 4
    assert all(r["collapsed"] is False for r in pg_rows)
    assert len(pg_data) == 12
    assert sum(p["type"] == "stat" for p in pg_data) == 6
    assert sum(p["type"] == "timeseries" for p in pg_data) == 4
    assert [p["title"] for p in pg_data if p["type"] == "bargauge"] == ["Tamanho por Banco (Bytes)"]
    pg_table = next(p for p in pg_data if p["type"] == "table")
    assert pg_table["title"] == "Saúde por Banco"
    assert all(t.get("format") == "table" and t.get("instant") is True for t in pg_table["targets"])
    transform_ids = [t["id"] for t in pg_table["transformations"]]
    assert transform_ids == ["merge", "organize"]
    renamed = pg_table["transformations"][1]["options"]["renameByName"]
    assert renamed["Value #A"] == "Conexões"
    assert renamed["Value #B"] == "Tamanho"
    assert renamed["Value #C"] == "Cache Hit %"
    assert renamed["Value #D"] == "Deadlocks"

    pg_exprs = [target["expr"] for panel in pg_data for target in panel["targets"]]
    assert sum("$datname" in expr for expr in pg_exprs) >= 10


def test_grafana_values_and_ci_wiring() -> None:
    values = yaml.safe_load(GRAFANA_VALUES_YAML.read_text(encoding="utf-8"))
    providers: dict[str, dict[str, Any]] = {}
    for file_cfg in values["dashboardProviders"].values():
        for provider in file_cfg["providers"]:
            providers[provider["name"]] = provider

    assert providers["lab"]["folder"] == "CNPJ Intel"
    assert providers["lab"]["options"]["path"] == "/var/lib/grafana/dashboards/lab"
    assert providers["airflow"]["folder"] == "Airflow"
    assert providers["airflow"]["options"]["path"] == "/var/lib/grafana/dashboards/airflow"
    assert providers["kubernetes"]["folder"] == "Kubernetes"
    assert providers["kubernetes"]["options"]["path"] == "/var/lib/grafana/dashboards/kubernetes"
    assert providers["postgres"]["folder"] == "PostgreSQL"
    assert providers["postgres"]["options"]["path"] == "/var/lib/grafana/dashboards/postgres"

    assert values["dashboardsConfigMaps"] == {
        "lab": "cnpj-demo-dashboard",
        "airflow": "airflow-health-dashboard",
        "kubernetes": "kubernetes-health-dashboard",
        "postgres": "postgres-health-dashboard",
    }

    ci = yaml.safe_load(CI_YAML.read_text(encoding="utf-8"))
    k8s_steps = ci["jobs"]["k8s-manifests"]["steps"]
    validate_cmd = next(
        step["run"] for step in k8s_steps if step.get("name") == "Validate raw Kubernetes manifests"
    )
    assert "infra/observability/prometheus.yaml" in validate_cmd
    assert "infra/observability/kube-state-metrics.yaml" in validate_cmd
    assert "infra/observability/postgres-exporter.yaml" in validate_cmd
    assert "infra/observability/dashboards.yaml" in validate_cmd
