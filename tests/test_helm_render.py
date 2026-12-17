"""Helm render contract for infra/airflow: chart-native bundles and bounded bundle storage."""

from __future__ import annotations

import configparser
import json
import os
import shutil
import subprocess
from functools import cache
from pathlib import Path
from typing import Any

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
AIRFLOW_VALUES_DIR = REPO_ROOT / "infra" / "airflow"
BASE_VALUES = AIRFLOW_VALUES_DIR / "values.yaml"
GIT_BUNDLE_VALUES = AIRFLOW_VALUES_DIR / "values-git-bundle.yaml"
LOCAL_HELM_HOME = REPO_ROOT / ".local" / "helm"

CHART = "apache-airflow/airflow"
CHART_VERSION = "1.22.0"
NAMESPACE = "airflow"
BUNDLE_STORAGE_PATH = "/opt/airflow/dag_bundles"
DAGS_PATH = "/opt/airflow/dags"
GIT_REPO_PATH = "/var/lib/cnpj-git"
SHARED_LOGS_PATH = "/var/lib/cnpj-git/logs"
LOGS_MOUNT_PATH = "/opt/airflow/logs-shared"
IMAGE_REPOSITORY = "k3d-cnpj-registry.localhost:5111/cnpj-intel-airflow"


def _helm_env() -> dict[str, str]:
    """Use the repo-local Helm home when it exists, else the default one."""
    env = dict(os.environ)
    if (LOCAL_HELM_HOME / "config").is_dir():
        env["HELM_CONFIG_HOME"] = str(LOCAL_HELM_HOME / "config")
        env["HELM_CACHE_HOME"] = str(LOCAL_HELM_HOME / "cache")
        env["HELM_DATA_HOME"] = str(LOCAL_HELM_HOME / "data")
    return env


def _helm_binary() -> str:
    binary = shutil.which("helm")
    if binary is None:
        pytest.skip("helm binary is not installed")
    return binary


def _run_helm(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 - fixed binary resolved via shutil.which
        [_helm_binary(), *args],
        capture_output=True,
        check=False,
        env=_helm_env(),
        text=True,
    )


def _ensure_chart_resolves() -> None:
    """Skip only when the chart repository index (or network) is unavailable."""
    probe = _run_helm("show", "chart", CHART, "--version", CHART_VERSION)
    if probe.returncode != 0:
        pytest.skip(
            f"{CHART} {CHART_VERSION} is not resolvable offline: {probe.stderr.strip()[:200]}"
        )


@cache
def _render_raw(values_files: tuple[str, ...]) -> str:
    _ensure_chart_resolves()
    args = ["template", NAMESPACE, CHART, "--version", CHART_VERSION, "--namespace", NAMESPACE]
    for path in values_files:
        args.extend(["--values", path])
    completed = _run_helm(*args)
    assert completed.returncode == 0, completed.stderr
    return completed.stdout


def _render(*values_files: Path) -> list[dict[str, Any]]:
    docs = yaml.safe_load_all(_render_raw(tuple(str(path) for path in values_files)))
    return [doc for doc in docs if isinstance(doc, dict)]


def _load_values(path: Path) -> dict[str, Any]:
    values = yaml.safe_load(path.read_text())
    assert isinstance(values, dict), f"{path} must be a YAML mapping"
    return values


def _find(docs: list[dict[str, Any]], *, kind: str, name: str) -> dict[str, Any]:
    matches = [
        doc
        for doc in docs
        if doc.get("kind") == kind and doc.get("metadata", {}).get("name") == name
    ]
    assert len(matches) == 1, f"expected exactly one {kind}/{name}, rendered {len(matches)}"
    return matches[0]


def _airflow_cfg(docs: list[dict[str, Any]]) -> str:
    config_map = _find(docs, kind="ConfigMap", name="airflow-config")
    cfg = config_map["data"]["airflow.cfg"]
    assert isinstance(cfg, str)
    return cfg


def _dag_processor_config(cfg: str) -> dict[str, str]:
    parser = configparser.RawConfigParser(strict=False)
    parser.read_string(cfg)
    return dict(parser.items("dag_processor"))


def _pod_template(docs: list[dict[str, Any]]) -> dict[str, Any]:
    config_map = _find(docs, kind="ConfigMap", name="airflow-config")
    pod = yaml.safe_load(config_map["data"]["pod_template_file.yaml"])
    assert isinstance(pod, dict)
    return pod


def _local_settings(docs: list[dict[str, Any]]) -> str:
    config_map = _find(docs, kind="ConfigMap", name="airflow-config")
    settings = config_map["data"]["airflow_local_settings.py"]
    assert isinstance(settings, str)
    return settings


def _volumes(pod_or_values: dict[str, Any]) -> dict[str, dict[str, Any]]:
    spec = pod_or_values.get("spec", pod_or_values)
    return {volume["name"]: volume for volume in spec["volumes"]}


def _mounted_paths(pod: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {mount["mountPath"]: mount for mount in pod["spec"]["containers"][0]["volumeMounts"]}


def _logging_config(cfg: str) -> dict[str, str]:
    parser = configparser.RawConfigParser(strict=False)
    parser.read_string(cfg)
    return dict(parser.items("logging"))


def _bundle_list(dag_processor: dict[str, str]) -> list[dict[str, Any]]:
    bundles = json.loads(dag_processor["dag_bundle_config_list"])
    assert isinstance(bundles, list)
    return bundles


def test_base_values_declares_chart_native_bundles() -> None:
    values = _load_values(BASE_VALUES)
    config = values["config"]

    assert (
        config["core"]["auth_manager"]
        == "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
    )

    dag_processor = config["dag_processor"]
    assert "dag_bundle_config_list" not in dag_processor, (
        "the chart template '{{ include \"dag_bundle_config_list\" . }}' must stay in charge"
    )
    assert dag_processor["dag_bundle_storage_path"] == BUNDLE_STORAGE_PATH

    bundles = values["dagProcessor"]["dagBundleConfigList"]
    assert [bundle["name"] for bundle in bundles] == ["dags-folder"]
    assert bundles[0]["classpath"] == "airflow.dag_processing.bundles.local.LocalDagBundle"
    assert bundles[0]["kwargs"] == {"path": DAGS_PATH}


def test_base_values_bounds_bundle_storage() -> None:
    values = _load_values(BASE_VALUES)

    assert values["config"]["logging"]["base_log_folder"] == LOGS_MOUNT_PATH

    volumes = _volumes(values)
    assert volumes["dag-bundles"]["emptyDir"]["sizeLimit"] == "1Gi"
    assert volumes["cnpj-dags"]["hostPath"]["path"] == "/var/lib/cnpj-dags"
    assert volumes["cnpj-logs"]["hostPath"]["path"] == SHARED_LOGS_PATH
    assert volumes["cnpj-logs"]["hostPath"]["type"] == "Directory"

    mounts = {mount["name"]: mount for mount in values["volumeMounts"]}
    assert mounts["dag-bundles"]["mountPath"] == BUNDLE_STORAGE_PATH
    assert mounts["cnpj-dags"]["mountPath"] == DAGS_PATH
    assert mounts["cnpj-dags"]["readOnly"] is True
    assert mounts["cnpj-logs"]["mountPath"] == LOGS_MOUNT_PATH


def test_git_bundle_values_replaces_folder_bundle() -> None:
    values = _load_values(GIT_BUNDLE_VALUES)

    assert "dags" not in values, "dags.persistence/dags.gitSync are already disabled in values.yaml"
    config = values.get("config", {})
    assert "dag_bundle_config_list" not in config.get("dag_processor", {}), (
        "raw dag_bundle_config_list string is replaced by dagProcessor.dagBundleConfigList"
    )

    bundles = values["dagProcessor"]["dagBundleConfigList"]
    assert [bundle["name"] for bundle in bundles] == ["cnpj-git"]
    bundle = bundles[0]
    assert bundle["classpath"] == "airflow.providers.git.bundles.git.GitDagBundle"
    assert bundle["kwargs"] == {
        "tracking_ref": "main",
        "subdir": "dags",
        "repo_url": "file:///var/lib/cnpj-git/repo.git",
        "refresh_interval": 30,
        "view_url_template": (
            "https://github.com/1cadumagalhaes/cnpj_intel/tree/{version}/{subdir}"
        ),
    }
    assert values["dagProcessor"]["env"] == [
        {"name": "GIT_CONFIG_GLOBAL", "value": "/opt/airflow/config/gitconfig"},
    ]
    gitconfig = values["extraConfigMaps"]["airflow-git-safe-directory"]["data"]
    assert f"directory = {GIT_REPO_PATH}/repo.git" in gitconfig
    assert values["workers"]["kubernetes"]["env"] == [
        {"name": "GIT_CONFIG_GLOBAL", "value": "/opt/airflow/config/gitconfig"},
    ]


def test_git_bundle_values_keeps_bounded_bundle_storage() -> None:
    values = _load_values(GIT_BUNDLE_VALUES)

    volumes = _volumes(values)
    assert volumes["cnpj-git"]["hostPath"]["path"] == GIT_REPO_PATH
    assert volumes["dag-bundles"]["emptyDir"]["sizeLimit"] == "1Gi"
    assert volumes["cnpj-logs"]["hostPath"]["path"] == SHARED_LOGS_PATH

    mounts = {mount["name"]: mount for mount in values["volumeMounts"]}
    assert mounts["cnpj-git"]["mountPath"] == GIT_REPO_PATH
    assert mounts["cnpj-git"]["readOnly"] is True
    assert mounts["dag-bundles"]["mountPath"] == BUNDLE_STORAGE_PATH
    assert mounts["cnpj-logs"]["mountPath"] == LOGS_MOUNT_PATH


def test_base_render_config_exposes_folder_bundle() -> None:
    docs = _render(BASE_VALUES)
    dag_processor = _dag_processor_config(_airflow_cfg(docs))

    assert dag_processor["dag_bundle_storage_path"] == BUNDLE_STORAGE_PATH
    bundles = _bundle_list(dag_processor)
    assert [bundle["name"] for bundle in bundles] == ["dags-folder"]
    assert bundles[0]["classpath"] == "airflow.dag_processing.bundles.local.LocalDagBundle"
    assert bundles[0]["kwargs"] == {"path": DAGS_PATH}


def test_base_render_worker_pod_mounts_bundle_storage() -> None:
    docs = _render(BASE_VALUES)
    pod = _pod_template(docs)

    mounts = _mounted_paths(pod)
    assert mounts[DAGS_PATH]["name"] == "cnpj-dags"
    assert mounts[DAGS_PATH]["readOnly"] is True
    assert mounts[BUNDLE_STORAGE_PATH]["name"] == "dag-bundles"
    assert _volumes(pod)["dag-bundles"]["emptyDir"]["sizeLimit"] == "1Gi"

    container_images = [container["image"] for container in pod["spec"]["containers"]]
    assert container_images == [f"{IMAGE_REPOSITORY}:latest"]

    assert "apache/airflow:3.4.0" not in _render_raw((str(BASE_VALUES),))


def test_git_bundle_render_config_exposes_git_bundle() -> None:
    docs = _render(BASE_VALUES, GIT_BUNDLE_VALUES)
    dag_processor = _dag_processor_config(_airflow_cfg(docs))

    assert dag_processor["dag_bundle_storage_path"] == BUNDLE_STORAGE_PATH
    bundles = _bundle_list(dag_processor)
    assert [bundle["name"] for bundle in bundles] == ["cnpj-git"]
    kwargs = bundles[0]["kwargs"]
    assert bundles[0]["classpath"] == "airflow.providers.git.bundles.git.GitDagBundle"
    assert kwargs["tracking_ref"] == "main"
    assert kwargs["subdir"] == "dags"
    assert kwargs["refresh_interval"] == 30
    assert kwargs["repo_url"] == "file:///var/lib/cnpj-git/repo.git"
    assert "{version}" in kwargs["view_url_template"]


def test_git_bundle_render_worker_pod_mounts_git_repo_and_bundle_storage() -> None:
    docs = _render(BASE_VALUES, GIT_BUNDLE_VALUES)
    pod = _pod_template(docs)

    mounts = _mounted_paths(pod)
    assert mounts[GIT_REPO_PATH]["name"] == "cnpj-git"
    assert mounts[GIT_REPO_PATH]["readOnly"] is True
    assert mounts[BUNDLE_STORAGE_PATH]["name"] == "dag-bundles"
    assert _volumes(pod)["dag-bundles"]["emptyDir"]["sizeLimit"] == "1Gi"
    assert mounts["/opt/airflow/config/gitconfig"]["name"] == "git-safe-directory"
    assert _volumes(pod)["git-safe-directory"]["configMap"]["name"] == (
        "airflow-git-safe-directory"
    )
    env = {item["name"]: item.get("value") for item in pod["spec"]["containers"][0]["env"]}
    assert env["GIT_CONFIG_GLOBAL"] == "/opt/airflow/config/gitconfig"


def test_render_preloads_kubernetes_client_for_pod_deserialization() -> None:
    docs = _render(BASE_VALUES, GIT_BUNDLE_VALUES)
    settings = _local_settings(docs)
    assert "import kubernetes.client" in settings
    assert "__all__: list[str] = []" in settings


def test_render_shared_logs_for_api_server_and_workers() -> None:
    docs = _render(BASE_VALUES, GIT_BUNDLE_VALUES)
    assert _logging_config(_airflow_cfg(docs))["base_log_folder"] == LOGS_MOUNT_PATH

    api_server = _find(docs, kind="Deployment", name="airflow-api-server")
    api_mounts = {
        mount["mountPath"]: mount
        for mount in api_server["spec"]["template"]["spec"]["containers"][0]["volumeMounts"]
    }
    assert api_mounts[LOGS_MOUNT_PATH]["name"] == "cnpj-logs"
    api_volumes = _volumes(api_server["spec"]["template"])
    assert api_volumes["cnpj-logs"]["hostPath"]["path"] == SHARED_LOGS_PATH

    worker = _pod_template(docs)
    worker_mounts = _mounted_paths(worker)
    assert worker_mounts[LOGS_MOUNT_PATH]["name"] == "cnpj-logs"
    worker_volumes = _volumes(worker)
    assert worker_volumes["cnpj-logs"]["hostPath"]["path"] == SHARED_LOGS_PATH
