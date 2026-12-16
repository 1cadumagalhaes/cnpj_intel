"""AST contract and real Airflow 3.4.0 DagBag tests for Aula 3 DAGs.

The DAGs live in two directories: ``dags/`` holds the TaskFlow (``@dag``/``@task``) DAGs and
``dags_classic/`` holds the classic ``with DAG(...)`` comparison DAGs.
"""

from __future__ import annotations

import ast
from pathlib import Path

import cosmos.settings
import pytest
from airflow.dag_processing.dagbag import DagBag

REPO_ROOT = Path(__file__).resolve().parents[1]
DAGS_DIR = REPO_ROOT / "dags"
EXPECTED_DAG_FILES = {
    "synthetic_smoke.py",
    "git_bundle_smoke.py",
    "cnpj_pipeline.py",
    "exemplo_basico_taskflow.py",
}
EXPECTED_DAG_IDS = {
    "synthetic_smoke",
    "git_bundle_smoke",
    "cnpj_pipeline",
    "exemplo_basico_taskflow",
}
# DAGs written in the classic `with DAG(...)` style used for the aula comparison, as opposed to
# the TaskFlow `@dag`/`@task` style every DAG in `dags/` uses. They are kept apart on purpose.
DAGS_CLASSIC_DIR = REPO_ROOT / "dags_classic"
EXPECTED_CLASSIC_DAG_FILES = {
    "cnpj_pipeline_classic.py",
    "exemplo_basico_classic.py",
}
EXPECTED_CLASSIC_DAG_IDS = {
    "cnpj_pipeline_classic",
    "exemplo_basico_classic",
}
COMPARISON_EXAMPLE_TASK_IDS = {"inicio", "gerar_lote", "processar_lote", "resumo"}
DISALLOWED_TOP_LEVEL_IMPORTS = {"psycopg", "httpx", "requests"}


def _dag_files(dags_dir: Path = DAGS_DIR) -> list[Path]:
    return sorted(p for p in dags_dir.glob("*.py") if p.name != "__init__.py")


def _top_level_import_roots(tree: ast.Module) -> set[str]:
    roots: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.Import):
            roots.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            roots.add(node.module.split(".")[0])
    return roots


def _has_dag_decorator(tree: ast.Module) -> bool:
    for node in ast.walk(tree):
        if not isinstance(node, ast.FunctionDef):
            continue
        for dec in node.decorator_list:
            target = dec.func if isinstance(dec, ast.Call) else dec
            if isinstance(target, ast.Name) and target.id == "dag":
                return True
            if isinstance(target, ast.Attribute) and target.attr == "dag":
                return True
    return False


def _has_with_dag_context(tree: ast.Module) -> bool:
    for node in ast.walk(tree):
        if not isinstance(node, ast.With):
            continue
        for item in node.items:
            ctx = item.context_expr
            if isinstance(ctx, ast.Call):
                func = ctx.func
                if (isinstance(func, ast.Name) and func.id == "DAG") or (
                    isinstance(func, ast.Attribute) and func.attr == "DAG"
                ):
                    return True
    return False


def _has_sys_path_insert(tree: ast.Module) -> bool:
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if isinstance(func, ast.Attribute) and func.attr == "insert":
            val = func.value
            if (
                isinstance(val, ast.Attribute)
                and val.attr == "path"
                and isinstance(val.value, ast.Name)
                and val.value.id == "sys"
            ):
                return True
    return False


def _has_top_level_io_calls(tree: ast.Module) -> bool:
    forbidden_calls = {"open_connection", "connect", "get", "post", "urlopen"}
    for stmt in tree.body:
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            continue
        for node in ast.walk(stmt):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            if isinstance(func, ast.Name) and func.id in forbidden_calls:
                return True
            if isinstance(func, ast.Attribute) and func.attr in forbidden_calls:
                return True
    return False


def test_dags_directory_matches_expected_set() -> None:
    actual = {p.name for p in _dag_files(DAGS_DIR)}
    assert actual == EXPECTED_DAG_FILES


def test_dags_classic_directory_matches_expected_set() -> None:
    actual = {p.name for p in _dag_files(DAGS_CLASSIC_DIR)}
    assert actual == EXPECTED_CLASSIC_DAG_FILES


@pytest.mark.parametrize("dag_file", _dag_files(DAGS_DIR), ids=lambda p: p.name)
def test_dag_ast_contract(dag_file: Path) -> None:
    source = dag_file.read_text(encoding="utf-8")
    assert "5861" not in source
    assert "/opt/course" not in source

    tree = ast.parse(source, filename=str(dag_file))
    assert _has_dag_decorator(tree), f"{dag_file.name} must define at least one @dag"
    assert not _has_with_dag_context(tree), f"{dag_file.name} must not use `with DAG(...)`"
    assert not _has_sys_path_insert(tree), f"{dag_file.name} must not call sys.path.insert"

    top_imports = _top_level_import_roots(tree)
    assert top_imports & DISALLOWED_TOP_LEVEL_IMPORTS == set(), (
        f"{dag_file.name} imports disallowed runtime/network libs at top level"
    )
    assert not _has_top_level_io_calls(tree), (
        f"{dag_file.name} must not execute DB/network calls at module top level"
    )


@pytest.mark.parametrize("dag_file", _dag_files(DAGS_CLASSIC_DIR), ids=lambda p: p.name)
def test_dags_classic_ast_contract(dag_file: Path) -> None:
    source = dag_file.read_text(encoding="utf-8")
    assert "5861" not in source
    assert "/opt/course" not in source

    tree = ast.parse(source, filename=str(dag_file))
    assert _has_with_dag_context(tree), f"{dag_file.name} must use `with DAG(...)`"
    assert not _has_dag_decorator(tree), f"{dag_file.name} must not define any @dag"
    assert not _has_sys_path_insert(tree), f"{dag_file.name} must not call sys.path.insert"

    top_imports = _top_level_import_roots(tree)
    assert top_imports & DISALLOWED_TOP_LEVEL_IMPORTS == set(), (
        f"{dag_file.name} imports disallowed runtime/network libs at top level"
    )
    assert not _has_top_level_io_calls(tree), (
        f"{dag_file.name} must not execute DB/network calls at module top level"
    )


def test_airflow_dagbag_parses_all_dags_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    monkeypatch.setenv("AIRFLOW__COSMOS__ENABLE_CACHE_DBT_LS", "false")
    monkeypatch.setattr(cosmos.settings, "enable_cache_dbt_ls", False)

    bag = DagBag(dag_folder=str(DAGS_DIR))
    assert bag.import_errors == {}
    assert set(bag.dags.keys()) == EXPECTED_DAG_IDS

    for dag_id, dag_obj in bag.dags.items():
        assert dag_obj.catchup is False, f"{dag_id} must set catchup=False"
        assert dag_obj.start_date is not None, f"{dag_id} must have start_date"
        assert dag_obj.start_date.tzinfo is not None, f"{dag_id} start_date must be tz-aware"
        utcoffset = dag_obj.start_date.utcoffset()
        assert utcoffset is not None
        assert utcoffset.total_seconds() == 0

    pipeline_dag = bag.dags["cnpj_pipeline"]
    assert getattr(pipeline_dag, "schedule", None) is None
    assert pipeline_dag.max_active_runs == 1
    required_tasks = {
        "resolve_sources",
        "load_raw_archive",
        "dbt_warehouse.stg_cnaes_run",
        "dbt_warehouse.fct_mercado_cnpj_run",
        "dbt_warehouse.dim_uf_resumo_run",
        "dbt_warehouse.dbt_test",
    }
    assert required_tasks.issubset(set(pipeline_dag.task_ids))

    # Aula comparison DAGs are teaching material: manual/backfill only, never auto-scheduled.
    taskflow_comparison_dag = bag.dags["exemplo_basico_taskflow"]
    assert taskflow_comparison_dag.is_paused_upon_creation is True
    assert getattr(taskflow_comparison_dag, "schedule", None) is None
    assert taskflow_comparison_dag.catchup is False
    assert set(taskflow_comparison_dag.task_ids) == COMPARISON_EXAMPLE_TASK_IDS


def test_airflow_dagbag_parses_classic_dags_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    monkeypatch.setenv("AIRFLOW__COSMOS__ENABLE_CACHE_DBT_LS", "false")
    monkeypatch.setattr(cosmos.settings, "enable_cache_dbt_ls", False)

    bag = DagBag(dag_folder=str(DAGS_CLASSIC_DIR))
    assert bag.import_errors == {}
    assert set(bag.dags.keys()) == EXPECTED_CLASSIC_DAG_IDS

    for classic_dag_id in sorted(EXPECTED_CLASSIC_DAG_IDS):
        classic_dag = bag.dags[classic_dag_id]
        assert classic_dag.is_paused_upon_creation is True
        assert getattr(classic_dag, "schedule", None) is None
        assert classic_dag.catchup is False

    # The classic mirror must expose the same task set as the TaskFlow `cnpj_pipeline`.
    required_tasks = {
        "resolve_sources",
        "load_raw_archive",
        "dbt_warehouse.stg_cnaes_run",
        "dbt_warehouse.fct_mercado_cnpj_run",
        "dbt_warehouse.dim_uf_resumo_run",
        "dbt_warehouse.dbt_test",
    }
    classic_pipeline_dag = bag.dags["cnpj_pipeline_classic"]
    assert required_tasks.issubset(set(classic_pipeline_dag.task_ids))

    assert set(bag.dags["exemplo_basico_classic"].task_ids) == COMPARISON_EXAMPLE_TASK_IDS
