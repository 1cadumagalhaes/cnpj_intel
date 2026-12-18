"""Static validation of the Argo CD UI exposure and App-of-Apps GitOps manifests."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
REPO_URL = "https://github.com/1cadumagalhaes/cnpj_intel.git"
EXPECTED_REVISION = "aula-06"


def _load_docs(rel_path: str) -> list[dict]:
    text = (REPO_ROOT / rel_path).read_text(encoding="utf-8")
    return [doc for doc in yaml.safe_load_all(text) if doc is not None]


def test_cluster_exposes_argocd_ui_on_18443() -> None:
    cluster = yaml.safe_load((REPO_ROOT / "infra/k3d/cluster.yaml").read_text(encoding="utf-8"))
    ports = {entry["port"]: entry.get("nodeFilters") for entry in cluster["ports"]}
    assert ports["127.0.0.1:18443:8443"] == ["loadbalancer"]


def test_cluster_exposes_argo_workflows_ui_on_12746() -> None:
    cluster = yaml.safe_load((REPO_ROOT / "infra/k3d/cluster.yaml").read_text(encoding="utf-8"))
    ports = {entry["port"]: entry.get("nodeFilters") for entry in cluster["ports"]}
    assert ports["127.0.0.1:12746:2746"] == ["loadbalancer"]


def test_argo_workflows_ui_manifest_exposes_loadbalancer_service() -> None:
    (service,) = _load_docs("infra/argo/argo-workflows-ui.yaml")
    assert service["apiVersion"] == "v1"
    assert service["kind"] == "Service"
    assert service["metadata"]["name"] == "argo-workflows-ui"
    assert service["metadata"]["namespace"] == "argo"
    assert service["metadata"]["labels"] == {
        "app.kubernetes.io/part-of": "argo-workflows",
        "app.kubernetes.io/owner": "cnpj-intel",
    }
    spec = service["spec"]
    assert spec["type"] == "LoadBalancer"
    assert spec["selector"] == {"app": "argo-server"}
    assert spec["ports"] == [{"name": "http", "port": 2746, "targetPort": 2746, "protocol": "TCP"}]


def test_argo_workflows_kustomization_patches_argo_server_http_without_login() -> None:
    kustomization = yaml.safe_load(
        (REPO_ROOT / "infra/argo/workflows-install/kustomization.yaml").read_text(encoding="utf-8")
    )
    patches = kustomization["patches"]
    assert len(patches) == 1
    patch_entry = patches[0]
    assert patch_entry["target"] == {
        "group": "apps",
        "version": "v1",
        "kind": "Deployment",
        "name": "argo-server",
    }
    patch_doc = yaml.safe_load(patch_entry["patch"])
    containers = patch_doc["spec"]["template"]["spec"]["containers"]
    server = next(c for c in containers if c["name"] == "argo-server")
    assert server["args"] == ["server", "--namespaced", "--auth-mode=server", "--secure=false"]
    assert server["readinessProbe"] == {"httpGet": {"scheme": "HTTP"}}


def test_airflow_migration_job_is_argocd_sync_hook_with_delete_policy() -> None:
    values = yaml.safe_load((REPO_ROOT / "infra/airflow/values.yaml").read_text(encoding="utf-8"))
    annotations = values["migrateDatabaseJob"]["jobAnnotations"]
    assert annotations["argocd.argoproj.io/hook"] == "Sync"
    assert annotations["argocd.argoproj.io/hook-delete-policy"] == "BeforeHookCreation"


def test_argocd_ui_manifest_exposes_insecure_server_and_loadbalancer_service() -> None:
    docs = _load_docs("infra/argo/argocd-ui.yaml")
    assert [doc["kind"] for doc in docs] == ["ConfigMap", "Service"]
    config_map, service = docs

    labels = {
        "app.kubernetes.io/part-of": "argocd",
        "app.kubernetes.io/owner": "cnpj-intel",
    }
    assert config_map["metadata"]["name"] == "argocd-cmd-params-cm"
    assert config_map["metadata"]["namespace"] == "argocd"
    assert config_map["metadata"]["labels"] == labels
    assert config_map["data"] == {"server.insecure": "true"}

    assert service["metadata"]["name"] == "argocd-ui"
    assert service["metadata"]["namespace"] == "argocd"
    assert service["metadata"]["labels"] == labels
    spec = service["spec"]
    assert spec["type"] == "LoadBalancer"
    assert spec["selector"] == {"app.kubernetes.io/name": "argocd-server"}
    assert spec["ports"] == [{"name": "http", "port": 8443, "targetPort": 8080, "protocol": "TCP"}]


def test_root_app_is_app_of_apps_for_infra_argo_apps() -> None:
    (root,) = _load_docs("infra/argo/root-app.yaml")
    assert root["apiVersion"] == "argoproj.io/v1alpha1"
    assert root["kind"] == "Application"
    assert root["metadata"]["name"] == "cnpj-platform"
    assert root["metadata"]["namespace"] == "argocd"
    spec = root["spec"]
    assert spec["project"] == "default"
    assert spec["source"] == {
        "repoURL": REPO_URL,
        "targetRevision": EXPECTED_REVISION,
        "path": "infra/argo/apps",
    }
    assert spec["destination"] == {
        "server": "https://kubernetes.default.svc",
        "namespace": "argocd",
    }
    assert spec["syncPolicy"] == {
        "automated": {"prune": True, "selfHeal": True},
        "syncOptions": ["ServerSideApply=true"],
    }


def test_project_lists_allowed_repos_destinations_and_cluster_resources() -> None:
    (project,) = _load_docs("infra/argo/apps/project.yaml")
    assert project["apiVersion"] == "argoproj.io/v1alpha1"
    assert project["kind"] == "AppProject"
    assert project["metadata"]["name"] == "cnpj-intel"
    spec = project["spec"]
    assert spec["sourceRepos"] == [
        REPO_URL,
        "https://airflow.apache.org",
        "https://grafana.github.io/helm-charts",
    ]
    destinations = {(item["server"], item["namespace"]) for item in spec["destinations"]}
    assert destinations == {
        ("https://kubernetes.default.svc", namespace)
        for namespace in ("data", "airflow", "monitoring", "argo-demo", "argocd")
    }
    assert spec["clusterResourceWhitelist"] == [
        {"group": "", "kind": "Namespace"},
        {"group": "rbac.authorization.k8s.io", "kind": "ClusterRole"},
        {"group": "rbac.authorization.k8s.io", "kind": "ClusterRoleBinding"},
    ]


def test_apps_directory_contains_project_and_five_child_apps() -> None:
    names = sorted(path.name for path in (REPO_ROOT / "infra/argo/apps").glob("*.yaml"))
    assert names == [
        "airflow.yaml",
        "demo.yaml",
        "grafana.yaml",
        "monitoring.yaml",
        "project.yaml",
        "warehouse.yaml",
    ]


CHILD_APPS = (
    ("warehouse.yaml", "cnpj-warehouse", "0", "data"),
    ("airflow.yaml", "cnpj-airflow", "1", "airflow"),
    ("monitoring.yaml", "cnpj-monitoring", "1", "monitoring"),
    ("grafana.yaml", "cnpj-grafana", "1", "monitoring"),
    ("demo.yaml", "cnpj-argo-demo", "2", "argo-demo"),
)


@pytest.mark.parametrize(("filename", "name", "wave", "namespace"), CHILD_APPS)
def test_child_applications_sync_policy_wave_and_namespace(
    filename: str, name: str, wave: str, namespace: str
) -> None:
    (application,) = _load_docs(f"infra/argo/apps/{filename}")
    assert application["apiVersion"] == "argoproj.io/v1alpha1"
    assert application["kind"] == "Application"
    assert application["metadata"]["name"] == name
    assert application["metadata"]["namespace"] == "argocd"
    assert application["metadata"]["annotations"]["argocd.argoproj.io/sync-wave"] == wave
    spec = application["spec"]
    assert spec["project"] == "cnpj-intel"
    assert spec["destination"] == {
        "server": "https://kubernetes.default.svc",
        "namespace": namespace,
    }
    assert spec["syncPolicy"] == {
        "automated": {"prune": True, "selfHeal": True},
        "syncOptions": ["CreateNamespace=true", "ServerSideApply=true"],
    }


@pytest.mark.parametrize(
    ("filename", "path", "exclude"),
    [
        ("warehouse.yaml", "infra/warehouse", "*.patch.yaml"),
        ("monitoring.yaml", "infra/observability", "grafana-values.yaml"),
        ("demo.yaml", "infra/argo/demo", None),
    ],
)
def test_directory_applications_point_to_repo_revision_and_path(
    filename: str, path: str, exclude: str | None
) -> None:
    (application,) = _load_docs(f"infra/argo/apps/{filename}")
    source = application["spec"]["source"]
    assert source["repoURL"] == REPO_URL
    assert source["targetRevision"] == EXPECTED_REVISION
    assert source["path"] == path
    assert (REPO_ROOT / path).is_dir()
    if exclude is None:
        assert "directory" not in source
    else:
        assert source["directory"] == {"exclude": exclude}


@pytest.mark.parametrize(
    ("filename", "chart_repo", "chart", "version", "values_file"),
    [
        (
            "airflow.yaml",
            "https://airflow.apache.org",
            "airflow",
            "1.22.0",
            "infra/airflow/values.yaml",
        ),
        (
            "grafana.yaml",
            "https://grafana.github.io/helm-charts",
            "grafana",
            "8.11.3",
            "infra/observability/grafana-values.yaml",
        ),
    ],
)
def test_helm_applications_use_chart_and_values_ref(
    filename: str,
    chart_repo: str,
    chart: str,
    version: str,
    values_file: str,
) -> None:
    (application,) = _load_docs(f"infra/argo/apps/{filename}")
    spec = application["spec"]
    assert "source" not in spec
    helm_source, values_source = spec["sources"]
    assert helm_source["repoURL"] == chart_repo
    assert helm_source["chart"] == chart
    assert helm_source["targetRevision"] == version
    assert helm_source["helm"]["valueFiles"] == [f"$values/{values_file}"]
    assert values_source == {
        "repoURL": REPO_URL,
        "targetRevision": EXPECTED_REVISION,
        "ref": "values",
    }
    assert (REPO_ROOT / values_file).is_file()


def test_workflow_smoke_is_multistep_restricted_dag() -> None:
    (workflow,) = _load_docs("infra/argo/workflow-smoke.yaml")
    assert workflow["apiVersion"] == "argoproj.io/v1alpha1"
    assert workflow["kind"] == "Workflow"

    spec = workflow["spec"]
    assert spec["entrypoint"] == "cnpj-demo-dag"
    assert spec["serviceAccountName"] == "cnpj-workflow-executor"

    volumes = {vol["name"]: vol for vol in spec["volumes"]}
    assert "out" in volumes
    assert "emptyDir" in volumes["out"]

    templates = {tmpl["name"]: tmpl for tmpl in spec["templates"]}
    assert {"cnpj-demo-dag", "emitir-contagem", "validar-consolidacao"}.issubset(templates)

    dag_tasks = {task["name"]: task for task in templates["cnpj-demo-dag"]["dag"]["tasks"]}
    assert {"verificar-empresas", "verificar-estabelecimentos", "consolidar-prova"}.issubset(
        dag_tasks
    )
    assert dag_tasks["consolidar-prova"]["dependencies"] == [
        "verificar-empresas",
        "verificar-estabelecimentos",
    ]

    emitir = templates["emitir-contagem"]
    assert emitir["container"]["volumeMounts"] == [{"name": "out", "mountPath": "/mnt/out"}]
    assert emitir["outputs"]["parameters"] == [
        {"name": "contagem", "valueFrom": {"path": "/mnt/out/contagem.txt"}}
    ]

    expected_image = (
        "busybox:1.37.0@sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec"
    )
    for tmpl_name in ("emitir-contagem", "validar-consolidacao"):
        container = templates[tmpl_name]["container"]
        assert container["image"] == expected_image
        sec = container["securityContext"]
        assert sec["runAsNonRoot"] is True
        assert sec["readOnlyRootFilesystem"] is True
        assert sec["allowPrivilegeEscalation"] is False
        assert sec["capabilities"]["drop"] == ["ALL"]
