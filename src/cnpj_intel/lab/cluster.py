"""k3d cluster lifecycle, ownership checks, image build/push, and bare git bundle sync."""

from __future__ import annotations

import json
import os
import shutil
import stat
import subprocess
import time
from pathlib import Path

import yaml

from cnpj_intel.lab.config import (
    CLUSTER_NAME,
    IMAGE_NAME,
    KUBE_CLUSTER,
    KUBE_CONTEXT,
    KUBE_USER,
    REGISTRY_HOST,
    REGISTRY_PORT,
    LabError,
    LabPaths,
    assert_no_symlinks,
    assert_safe_local_tree,
    default_kubeconfig_path,
    repo_identity,
    run_cmd,
)


def _format_cmd_error(exc: subprocess.CalledProcessError, action: str) -> LabError:
    detail = (exc.stderr or exc.stdout or str(exc)).strip()
    return LabError(f"{action} failed (exit {exc.returncode}): {detail}")


def render_k3d_config(
    template: Path,
    output: Path,
    root: Path,
    dags_dir: Path,
    git_origin_dir: Path,
    repo_id: str,
) -> Path:
    """Render infra/k3d/cluster.yaml placeholders into an isolated .local/k3d/cluster.yaml."""
    if not template.is_file():
        raise LabError(f"Missing k3d template: {template}")
    if not dags_dir.is_dir():
        raise LabError(f"Expected repository dags directory: {dags_dir}")
    if not git_origin_dir.is_dir():
        raise LabError(f"Expected local git-origin directory: {git_origin_dir}")

    dags_str = str(dags_dir.resolve())
    git_str = str(git_origin_dir.resolve())
    for label, value in (("dags_dir", dags_str), ("git_origin_dir", git_str)):
        if any(ch in value for ch in (":", "\n", "\r")):
            raise LabError(f"Unsupported character in {label} path for k3d mount: {value}")
    if not repo_id or any(ch.isspace() for ch in repo_id):
        raise LabError(f"Invalid repo identity: {repo_id!r}")

    contents = template.read_text(encoding="utf-8")
    for placeholder in ("__DAGS_PATH__", "__GIT_ORIGIN_PATH__", "__REPO_ID__"):
        if placeholder not in contents:
            raise LabError(f"Expected placeholder {placeholder} in {template}")

    rendered = (
        contents.replace("__DAGS_PATH__", dags_str)
        .replace("__GIT_ORIGIN_PATH__", git_str)
        .replace("__REPO_ID__", repo_id)
    )
    assert_no_symlinks(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(rendered, encoding="utf-8")
    return output


def _k3d_cluster_list() -> list[dict[str, object]]:
    proc = run_cmd(["k3d", "cluster", "list", "-o", "json"], check=False, timeout=15)
    if proc.returncode != 0:
        return []
    try:
        data = json.loads(proc.stdout or "[]")
    except json.JSONDecodeError:
        return []
    return [item for item in data if isinstance(item, dict)] if isinstance(data, list) else []


def cluster_exists() -> bool:
    """Return True if the cnpj-intel k3d cluster is present."""
    return any(item.get("name") == CLUSTER_NAME for item in _k3d_cluster_list())


def cluster_running() -> bool:
    """Return True if the cnpj-intel k3d cluster has at least one running server."""
    for item in _k3d_cluster_list():
        if item.get("name") == CLUSTER_NAME:
            raw_running = item.get("serversRunning", 0)
            running = int(raw_running) if isinstance(raw_running, (int, float, str)) else 0
            return running > 0
    return False


def verify_cluster_ownership(root: Path) -> None:
    """Verify Docker containers for k3d-cnpj-intel carry this repo's cnpj-intel.lab/repo label."""
    expected_id = repo_identity(root)
    ps_proc = run_cmd(
        [
            "docker",
            "ps",
            "-a",
            "--filter",
            f"name=^/k3d-{CLUSTER_NAME}-",
            "--format",
            "{{.Names}}",
        ],
        check=False,
        timeout=15,
    )
    if ps_proc.returncode != 0:
        raise LabError(f"Unable to list Docker containers for cluster {CLUSTER_NAME}")
    names = [line.strip() for line in (ps_proc.stdout or "").splitlines() if line.strip()]
    if len(names) < 2:
        raise LabError(
            f"Cluster {CLUSTER_NAME} has fewer than 2 containers ({names}); refusing reuse/delete."
        )

    inspect_proc = run_cmd(["docker", "inspect", *names], check=False, timeout=15)
    if inspect_proc.returncode != 0:
        raise LabError(f"Unable to inspect cluster containers: {inspect_proc.stderr}")
    try:
        inspected = json.loads(inspect_proc.stdout or "[]")
    except json.JSONDecodeError as exc:
        raise LabError(f"Invalid JSON from docker inspect: {exc}") from exc

    owned_nodes: list[dict[str, object]] = []
    for container in inspected:
        cname = container.get("Name", "<unknown>").lstrip("/")
        labels = (container.get("Config") or {}).get("Labels") or {}
        # k3d keeps helper containers (e.g. k3d-<cluster>-tools, role=noRole) and the
        # registry (role=registry) alongside cluster nodes; those are not rendered by
        # the cluster config labels, so only check server/agent/loadbalancer containers.
        if labels.get("k3d.role") not in {"server", "agent", "loadbalancer"}:
            continue
        owned_nodes.append(container)
        actual_id = labels.get("cnpj-intel.lab/repo")
        if actual_id != expected_id:
            raise LabError(
                f"Cluster container {cname} is not owned by {root} "
                f"(expected cnpj-intel.lab/repo={expected_id}, found {actual_id!r}); "
                "use --force to override on `down`."
            )
    if len(owned_nodes) < 2:
        raise LabError(
            f"Cluster {CLUSTER_NAME} has fewer than 2 node containers ({names}); "
            "refusing reuse/delete."
        )


def _make_world_readable_tree(path: Path) -> None:
    """Ensure non-root Airflow containers (UID 50000) can read the bare git repo."""
    for root_str, dirs, files in os.walk(path):
        root_path = Path(root_str)
        mode = root_path.stat().st_mode
        root_path.chmod(stat.S_IMODE(mode) | stat.S_IROTH | stat.S_IXOTH)
        for name in dirs:
            dpath = root_path / name
            dmode = dpath.stat().st_mode
            dpath.chmod(stat.S_IMODE(dmode) | stat.S_IROTH | stat.S_IXOTH)
        for name in files:
            fpath = root_path / name
            fmode = fpath.stat().st_mode
            add_bits = stat.S_IROTH | (stat.S_IXOTH if fmode & stat.S_IXUSR else 0)
            fpath.chmod(stat.S_IMODE(fmode) | add_bits)


def sync_git_bundle(root: Path, origin_dir: Path) -> str:
    """Push current HEAD into a bare repo at origin_dir on refs/heads/main (any branch)."""
    assert_no_symlinks(root / ".local", origin_dir.parent, origin_dir)
    try:
        sha_proc = run_cmd(["git", "-C", str(root), "rev-parse", "--verify", "HEAD^{commit}"])
    except subprocess.CalledProcessError as exc:
        raise LabError("Repository needs a committed HEAD before syncing git bundle.") from exc
    sha = sha_proc.stdout.strip()

    origin_dir.parent.mkdir(parents=True, exist_ok=True)
    parent_mode = origin_dir.parent.stat().st_mode
    origin_dir.parent.chmod(stat.S_IMODE(parent_mode) | stat.S_IROTH | stat.S_IXOTH)

    try:
        if not origin_dir.exists():
            run_cmd(["git", "init", "--bare", str(origin_dir)])
            run_cmd(
                ["git", "--git-dir", str(origin_dir), "symbolic-ref", "HEAD", "refs/heads/main"]
            )
        elif not origin_dir.is_dir():
            raise LabError(f"Expected bare git directory at {origin_dir}")

        run_cmd(
            ["git", "-C", str(root), "push", "--force", str(origin_dir), "HEAD:refs/heads/main"]
        )
        run_cmd(["git", "--git-dir", str(origin_dir), "pack-refs", "--all", "--prune"])
    except subprocess.CalledProcessError as exc:
        raise _format_cmd_error(exc, "sync-dags") from exc

    _make_world_readable_tree(origin_dir)
    return sha


def verify_kubeconfig(kubeconfig: Path, context: str = KUBE_CONTEXT) -> None:
    """Validate isolated kubeconfig file, current context, and loopback API server endpoint."""
    assert_no_symlinks(kubeconfig.parent, kubeconfig)
    if not kubeconfig.is_file():
        raise LabError(f"Missing repo-local kubeconfig: {kubeconfig}")
    try:
        ctx = run_cmd(
            ["kubectl", "--kubeconfig", str(kubeconfig), "config", "current-context"]
        ).stdout.strip()
    except subprocess.CalledProcessError as exc:
        raise _format_cmd_error(exc, "kubectl current-context") from exc
    if ctx != context:
        raise LabError(f"Refusing unexpected kubeconfig context {ctx!r} (expected {context!r})")

    try:
        server = run_cmd(
            [
                "kubectl",
                "--kubeconfig",
                str(kubeconfig),
                "--context",
                context,
                "config",
                "view",
                "--minify",
                "-o",
                "jsonpath={.clusters[0].cluster.server}",
            ]
        ).stdout.strip()
    except subprocess.CalledProcessError as exc:
        raise _format_cmd_error(exc, "kubectl config view") from exc

    if not (server.startswith("https://127.0.0.1:") or server.startswith("https://0.0.0.0:")):
        raise LabError(f"Refusing non-local Kubernetes API endpoint: {server!r}")


def _kubeconfig_entries(
    config: dict[str, object], key: str, source: Path
) -> list[dict[str, object]]:
    raw = config.get(key)
    if raw is None:
        return []
    if not isinstance(raw, list) or not all(isinstance(item, dict) for item in raw):
        raise LabError(f"Invalid kubeconfig '{key}' list in {source}")
    return [item for item in raw if isinstance(item, dict)]


def _normalize_kubeconfig(raw: str) -> str:
    """Rewrite a k3d kubeconfig to canonical cluster/context/user names."""
    try:
        loaded = yaml.safe_load(raw)
    except yaml.YAMLError as exc:
        raise LabError(f"Invalid kubeconfig YAML from k3d: {exc}") from exc
    if not isinstance(loaded, dict):
        raise LabError("Unexpected kubeconfig content from k3d (expected mapping)")

    placeholder = Path("<k3d>")
    contexts = _kubeconfig_entries(loaded, "contexts", placeholder)
    clusters = _kubeconfig_entries(loaded, "clusters", placeholder)
    users = _kubeconfig_entries(loaded, "users", placeholder)
    if not contexts or not clusters or not users:
        raise LabError("Unexpected kubeconfig content from k3d (missing cluster/context/user)")

    current = loaded.get("current-context")
    context_entry = next((item for item in contexts if item.get("name") == current), contexts[0])
    context_value = context_entry.get("context")
    if not isinstance(context_value, dict):
        raise LabError("Invalid kubeconfig context from k3d")
    cluster_entry = next(
        (item for item in clusters if item.get("name") == context_value.get("cluster")), None
    )
    user_entry = next(
        (item for item in users if item.get("name") == context_value.get("user")), None
    )
    if cluster_entry is None or user_entry is None:
        raise LabError("Invalid kubeconfig from k3d (context references missing cluster/user)")
    cluster_value = cluster_entry.get("cluster")
    user_value = user_entry.get("user")
    if not isinstance(cluster_value, dict) or not isinstance(user_value, dict):
        raise LabError("Invalid kubeconfig entries from k3d")

    canonical_context: dict[str, object] = {"cluster": KUBE_CLUSTER, "user": KUBE_USER}
    namespace = context_value.get("namespace")
    if isinstance(namespace, str) and namespace:
        canonical_context["namespace"] = namespace
    normalized: dict[str, object] = {
        "apiVersion": loaded.get("apiVersion", "v1"),
        "kind": "Config",
        "clusters": [{"name": KUBE_CLUSTER, "cluster": cluster_value}],
        "contexts": [{"name": KUBE_CONTEXT, "context": canonical_context}],
        "users": [{"name": KUBE_USER, "user": user_value}],
        "current-context": KUBE_CONTEXT,
        "preferences": loaded.get("preferences", {}),
    }
    return yaml.safe_dump(normalized, sort_keys=False)


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(content)
        os.chmod(tmp_path, 0o600)
        os.replace(tmp_path, path)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def _write_isolated_kubeconfig(paths: LabPaths) -> None:
    assert_safe_local_tree(paths, paths.kubeconfig)
    try:
        raw_kubeconfig = run_cmd(["k3d", "kubeconfig", "get", CLUSTER_NAME], timeout=30).stdout
    except subprocess.CalledProcessError as exc:
        raise _format_cmd_error(exc, "k3d kubeconfig get") from exc
    if not raw_kubeconfig.strip():
        raise LabError("k3d kubeconfig get returned empty output")
    rendered = _normalize_kubeconfig(raw_kubeconfig)

    tmp_path = paths.kubeconfig.with_name(f".kubeconfig.tmp.{os.getpid()}")
    assert_no_symlinks(tmp_path)
    fd = os.open(tmp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(rendered)
        os.chmod(tmp_path, 0o600)
        os.replace(tmp_path, paths.kubeconfig)
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def _load_kubeconfig_file(path: Path) -> dict[str, object]:
    if not path.exists():
        return {}
    if path.is_dir():
        raise LabError(f"Kubeconfig path is a directory: {path}")
    try:
        loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise LabError(f"Unable to read kubeconfig {path}: {exc}") from exc
    if loaded is None:
        return {}
    if not isinstance(loaded, dict):
        raise LabError(f"Invalid kubeconfig {path}: expected mapping")
    return loaded


def _read_previous_context(path: Path) -> str | None:
    """Return the kubectl context saved before the lab took over, if any."""
    try:
        value = path.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    return value or None


def _write_previous_context(path: Path, value: str) -> None:
    assert_no_symlinks(path)
    _atomic_write_text(path, f"{value}\n")


def _clear_previous_context(path: Path) -> bool:
    if not path.exists():
        return False
    try:
        path.unlink()
    except OSError:
        return False
    return True


def configure_default_kubeconfig(paths: LabPaths, *, target: Path | None = None) -> Path:
    """Merge this cluster's context into kubectl's default kubeconfig and select it."""
    verify_kubeconfig(paths.kubeconfig)
    source = _load_kubeconfig_file(paths.kubeconfig)
    source_clusters = _kubeconfig_entries(source, "clusters", paths.kubeconfig)
    source_contexts = _kubeconfig_entries(source, "contexts", paths.kubeconfig)
    source_users = _kubeconfig_entries(source, "users", paths.kubeconfig)
    cluster_entry = next(
        (item for item in source_clusters if item.get("name") == KUBE_CLUSTER), None
    )
    context_entry = next(
        (item for item in source_contexts if item.get("name") == KUBE_CONTEXT), None
    )
    user_entry = next((item for item in source_users if item.get("name") == KUBE_USER), None)
    if cluster_entry is None or context_entry is None or user_entry is None:
        raise LabError(f"Repo kubeconfig {paths.kubeconfig} is missing canonical entries")

    destination = target if target is not None else default_kubeconfig_path()
    config = _load_kubeconfig_file(destination)
    # Remember the context the user had before the lab stole it, so `down` can give it back.
    previous = config.get("current-context")
    if isinstance(previous, str) and previous and previous != KUBE_CONTEXT:
        _write_previous_context(paths.previous_context, previous)
    for key, name, source_entry in (
        ("clusters", KUBE_CLUSTER, cluster_entry),
        ("contexts", KUBE_CONTEXT, context_entry),
        ("users", KUBE_USER, user_entry),
    ):
        entries = _kubeconfig_entries(config, key, destination)
        entries = [item for item in entries if item.get("name") != name]
        entries.append(source_entry)
        config[key] = entries
    config.setdefault("apiVersion", "v1")
    config.setdefault("kind", "Config")
    config.setdefault("preferences", {})
    config["current-context"] = KUBE_CONTEXT
    write_target = destination.resolve() if destination.is_symlink() else destination
    _atomic_write_text(write_target, yaml.safe_dump(config, sort_keys=False))
    return destination


def remove_default_kubeconfig(paths: LabPaths, *, target: Path | None = None) -> bool:
    """Remove this lab's cluster/context/user and restore the previous kubectl context."""
    destination = target if target is not None else default_kubeconfig_path()
    previous_context = _read_previous_context(paths.previous_context)
    if not destination.exists():
        _clear_previous_context(paths.previous_context)
        return False
    config = _load_kubeconfig_file(destination)
    changed = False
    for key, name in (
        ("clusters", KUBE_CLUSTER),
        ("contexts", KUBE_CONTEXT),
        ("users", KUBE_USER),
    ):
        entries = _kubeconfig_entries(config, key, destination)
        kept = [item for item in entries if item.get("name") != name]
        if len(kept) != len(entries):
            changed = True
        config[key] = kept
    if config.get("current-context") == KUBE_CONTEXT:
        available = {
            item.get("name") for item in _kubeconfig_entries(config, "contexts", destination)
        }
        # Restore only a context that still exists after the lab entries were dropped.
        config["current-context"] = previous_context if previous_context in available else ""
        changed = True
    if _clear_previous_context(paths.previous_context):
        changed = True
    if not changed:
        return False
    config.setdefault("apiVersion", "v1")
    config.setdefault("kind", "Config")
    config.setdefault("preferences", {})
    write_target = destination.resolve() if destination.is_symlink() else destination
    _atomic_write_text(write_target, yaml.safe_dump(config, sort_keys=False))
    return True


ENV_BLOCK_BEGIN = "# >>> cnpj-lab kubeconfig >>>"
ENV_BLOCK_END = "# <<< cnpj-lab kubeconfig <<<"


def write_env_file(paths: LabPaths) -> Path:
    """Create/update the repo .env with the isolated KUBECONFIG export block."""
    env_path = paths.env_file
    assert_no_symlinks(env_path)
    if env_path.exists() and not env_path.is_file():
        raise LabError(f"Env path is not a regular file: {env_path}")
    existing = env_path.read_text(encoding="utf-8") if env_path.is_file() else ""
    kept: list[str] = []
    skipping = False
    for line in existing.splitlines():
        if line == ENV_BLOCK_BEGIN:
            skipping = True
            continue
        if line == ENV_BLOCK_END:
            skipping = False
            continue
        if not skipping:
            kept.append(line)
    while kept and not kept[-1].strip():
        kept.pop()
    if kept:
        kept.append("")
    kept.extend(
        [
            ENV_BLOCK_BEGIN,
            f'export KUBECONFIG="{paths.kubeconfig}"',
            ENV_BLOCK_END,
        ]
    )
    _atomic_write_text(env_path, "\n".join(kept) + "\n")
    return env_path


def remove_env_file(paths: LabPaths) -> bool:
    """Remove the cnpj-lab block from .env, deleting the file if nothing else remains."""
    env_path = paths.env_file
    if not env_path.exists() or not env_path.is_file():
        return False
    if env_path.is_symlink():
        raise LabError(f"Refusing symlinked env file: {env_path}")
    existing = env_path.read_text(encoding="utf-8")
    if ENV_BLOCK_BEGIN not in existing:
        return False
    kept: list[str] = []
    skipping = False
    for line in existing.splitlines():
        if line == ENV_BLOCK_BEGIN:
            skipping = True
            continue
        if line == ENV_BLOCK_END:
            skipping = False
            continue
        if not skipping:
            kept.append(line)
    while kept and not kept[-1].strip():
        kept.pop()
    if not any(line.strip() for line in kept):
        env_path.unlink()
        return True
    _atomic_write_text(env_path, "\n".join(kept) + "\n")
    return True


def _wait_for_two_ready_nodes(paths: LabPaths) -> None:
    base = ["kubectl", "--kubeconfig", str(paths.kubeconfig), "--context", KUBE_CONTEXT]
    try:
        run_cmd(
            [*base, "wait", "--for=condition=Ready", "nodes", "--all", "--timeout=5m"],
            timeout=310,
        )
        nodes_raw = run_cmd([*base, "get", "nodes", "-o", "json"], timeout=30).stdout
    except subprocess.CalledProcessError as exc:
        raise _format_cmd_error(exc, "wait for k3d nodes") from exc

    nodes = json.loads(nodes_raw).get("items", [])
    ready_count = sum(
        1
        for node in nodes
        if any(
            cond.get("type") == "Ready" and cond.get("status") == "True"
            for cond in node.get("status", {}).get("conditions", [])
        )
    )
    if len(nodes) != 2 or ready_count != 2:
        raise LabError(f"Expected 2 Ready nodes, found total={len(nodes)} ready={ready_count}")


def ensure_cluster(paths: LabPaths, *, verbose: bool = False) -> None:
    """Create or reuse the repo-owned k3d cluster and isolated kubeconfig."""
    assert_safe_local_tree(
        paths,
        paths.k3d_dir,
        paths.kubeconfig,
        paths.cluster_yaml,
        paths.git_origin_dir,
        paths.git_origin_repo,
    )
    paths.k3d_dir.mkdir(parents=True, exist_ok=True)
    paths.git_origin_dir.mkdir(parents=True, exist_ok=True)
    parent_mode = paths.git_origin_dir.stat().st_mode
    paths.git_origin_dir.chmod(stat.S_IMODE(parent_mode) | stat.S_IROTH | stat.S_IXOTH)
    # Airflow escreve logs como UID 50000 em /var/lib/cnpj-git/logs (mount k3d compartilhado).
    shared_logs_dir = paths.git_origin_dir / "logs"
    shared_logs_dir.mkdir(parents=True, exist_ok=True)
    shared_logs_dir.chmod(0o777)

    head_check = run_cmd(
        ["git", "-C", str(paths.root), "rev-parse", "--verify", "HEAD^{commit}"],
        check=False,
    )
    if head_check.returncode == 0:
        sync_git_bundle(paths.root, paths.git_origin_repo)

    render_k3d_config(
        paths.k3d_template,
        paths.cluster_yaml,
        paths.root,
        paths.dags_dir,
        paths.git_origin_dir,
        repo_identity(paths.root),
    )

    try:
        if cluster_exists():
            verify_cluster_ownership(paths.root)
            if not cluster_running():
                run_cmd(
                    ["k3d", "cluster", "start", CLUSTER_NAME],
                    timeout=180,
                    stream=verbose,
                )
        else:
            run_cmd(
                [
                    "k3d",
                    "cluster",
                    "create",
                    "--config",
                    str(paths.cluster_yaml),
                    "--kubeconfig-update-default=false",
                    "--wait",
                ],
                timeout=360,
                stream=verbose,
            )
            verify_cluster_ownership(paths.root)
    except subprocess.CalledProcessError as exc:
        raise _format_cmd_error(exc, "k3d cluster create/start") from exc

    _write_isolated_kubeconfig(paths)
    verify_kubeconfig(paths.kubeconfig)
    _wait_for_two_ready_nodes(paths)


def delete_cluster(paths: LabPaths, force: bool = False) -> None:
    """Delete the repo-owned k3d cluster, registry, and .local/k3d + .local/secrets state."""
    existing_paths = [
        p
        for p in (paths.local_dir, paths.k3d_dir, paths.kubeconfig, paths.secrets_dir)
        if p.exists() or p.is_symlink()
    ]
    if existing_paths:
        assert_no_symlinks(*existing_paths)

    if cluster_exists():
        if not force:
            verify_cluster_ownership(paths.root)
        try:
            run_cmd(["k3d", "cluster", "delete", CLUSTER_NAME], timeout=180)
        except subprocess.CalledProcessError as exc:
            raise _format_cmd_error(exc, "k3d cluster delete") from exc

    run_cmd(["k3d", "registry", "delete", REGISTRY_HOST], check=False, timeout=60)

    for target in (paths.k3d_dir, paths.secrets_dir):
        if target.exists():
            shutil.rmtree(target)


def build_and_push_image(root: Path) -> str:
    """Build custom Airflow image and push it to the local k3d registry."""
    sha_proc = run_cmd(["git", "-C", str(root), "rev-parse", "--short", "HEAD"], check=False)
    base_sha = (
        sha_proc.stdout.strip() if sha_proc.returncode == 0 and sha_proc.stdout.strip() else "local"
    )

    dirty_proc = run_cmd(["git", "-C", str(root), "status", "--porcelain"], check=False)
    is_dirty = dirty_proc.returncode != 0 or bool((dirty_proc.stdout or "").strip())
    tag = f"{base_sha}-dirty-{int(time.time())}" if is_dirty else base_sha

    reg_ref = f"{REGISTRY_HOST}:{REGISTRY_PORT}/{IMAGE_NAME}:{tag}"
    local_ref = f"localhost:{REGISTRY_PORT}/{IMAGE_NAME}:{tag}"
    reg_latest = f"{REGISTRY_HOST}:{REGISTRY_PORT}/{IMAGE_NAME}:latest"
    local_latest = f"localhost:{REGISTRY_PORT}/{IMAGE_NAME}:latest"

    try:
        run_cmd(
            [
                "docker",
                "build",
                "--build-arg",
                f"OCI_REVISION={base_sha}",
                "-t",
                reg_ref,
                "-t",
                local_ref,
                "-t",
                reg_latest,
                "-t",
                local_latest,
                str(root),
            ],
            capture=False,
            timeout=900,
        )
        run_cmd(["docker", "push", local_ref], capture=False, timeout=300)
        run_cmd(["docker", "push", local_latest], capture=False, timeout=300)
    except subprocess.CalledProcessError as exc:
        raise _format_cmd_error(exc, "docker build/push") from exc

    return tag
