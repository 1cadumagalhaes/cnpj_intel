"""Typer CLI entrypoint for cnpj-lab."""

from __future__ import annotations

import base64
from typing import Annotated, Literal

import typer

from cnpj_intel.lab.cluster import (
    build_and_push_image,
    configure_default_kubeconfig,
    delete_cluster,
    ensure_cluster,
    remove_default_kubeconfig,
    remove_env_file,
    sync_git_bundle,
    verify_kubeconfig,
    write_env_file,
)
from cnpj_intel.lab.config import (
    KUBE_CONTEXT,
    LOCAL_URLS,
    LabError,
    LabPaths,
    assert_no_symlinks,
    run_cmd,
)
from cnpj_intel.lab.deploy import deploy_modules, resolve_modules
from cnpj_intel.lab.preflight import (
    format_preflight_human,
    format_preflight_json,
    has_failures,
    run_preflight,
)
from cnpj_intel.lab.secrets import SECRET_GENERATORS
from cnpj_intel.lab.smoke import SmokeTarget, run_native_backfill, run_smoke
from cnpj_intel.lab.tailnet import (
    disable_serve,
    enable_serve,
    ports_for_modules,
    tailnet_dns_name,
    tailnet_urls,
)

app = typer.Typer(
    name="cnpj-lab",
    help=(
        "CLI local portável (Linux + WSL2) para k3d, Postgres, Airflow, "
        "KEDA, observabilidade e Argo."
    ),
    no_args_is_help=True,
)


def _fail(exc: LabError) -> None:
    typer.secho(f"Erro: {exc}", fg=typer.colors.RED, err=True)
    raise typer.Exit(code=1) from exc


@app.command("preflight")
def preflight(
    json_output: Annotated[
        bool,
        typer.Option("--json", help="Emitir diagnóstico estruturado em JSON."),
    ] = False,
) -> None:
    """Validar ambiente Linux/WSL2, binários, Docker, inotify e portas locais."""
    paths = LabPaths.from_root()
    results = run_preflight(paths.root)
    if json_output:
        typer.echo(format_preflight_json(results))
    else:
        typer.echo(format_preflight_human(results))
    if has_failures(results):
        raise typer.Exit(code=1)


@app.command("up")
def up(
    modules: Annotated[
        str,
        typer.Option(
            "--modules",
            help=(
                "Módulos a subir: core, all ou lista separada por vírgula "
                "(warehouse,airflow,fundamentals,keda,observability,argo)."
            ),
        ),
    ] = "core",
    git_bundle: Annotated[
        bool,
        typer.Option(
            "--git-bundle",
            help="Habilitar GitDagBundle apontando para .local/git-origin/repo.git.",
        ),
    ] = False,
    skip_build: Annotated[
        bool,
        typer.Option("--skip-build", help="Pular build/push da imagem Airflow ao subir."),
    ] = False,
    verbose: Annotated[
        bool,
        typer.Option("--verbose", "-v", help="Transmitir em tempo real a saída do k3d."),
    ] = False,
) -> None:
    """Executar preflight, garantir cluster k3d isolado e implantar os módulos selecionados."""
    paths = LabPaths.from_root()
    results = run_preflight(paths.root)
    if has_failures(results):
        typer.echo(format_preflight_human(results), err=True)
        raise typer.Exit(code=1)

    try:
        ensure_cluster(paths, verbose=verbose)
        deployed = deploy_modules(paths, modules, git_bundle=git_bundle, skip_build=skip_build)
        default_kubeconfig = configure_default_kubeconfig(paths)
        env_file = write_env_file(paths)
    except LabError as exc:
        _fail(exc)
    typer.echo(
        f"Lab pronto ({', '.join(deployed)}). Kubeconfig: {paths.kubeconfig} | "
        f"Contexto kubectl: {KUBE_CONTEXT} ({default_kubeconfig})"
    )
    typer.echo(f"Env gerado: {env_file}")
    typer.echo(f'Para exportar neste shell: source "{env_file}"')
    typer.echo(f'export KUBECONFIG="{paths.kubeconfig}"')


@app.command("down")
def down(
    force: Annotated[
        bool,
        typer.Option("--force", help="Remover cluster mesmo se o label de posse divergir."),
    ] = False,
) -> None:
    """Remover o cluster k3d, registry local e estado .local/k3d + .local/secrets."""
    paths = LabPaths.from_root()
    try:
        delete_cluster(paths, force=force)
        removed_context = remove_default_kubeconfig(paths)
        removed_env = remove_env_file(paths)
    except LabError as exc:
        _fail(exc)
    suffix = f" Contexto kubectl '{KUBE_CONTEXT}' removido." if removed_context else ""
    if removed_env:
        suffix += " Entrada do lab removida de .env."
    typer.echo(f"Cluster e segredos locais removidos.{suffix}")


@app.command("kubectl-setup")
def kubectl_setup() -> None:
    """Adicionar/atualizar o contexto k3d-cnpj-intel no kubeconfig padrão do kubectl."""
    paths = LabPaths.from_root()
    try:
        target = configure_default_kubeconfig(paths)
    except LabError as exc:
        _fail(exc)
    typer.echo(f"Contexto kubectl '{KUBE_CONTEXT}' configurado em {target}")


@app.command("kubectl-remove")
def kubectl_remove() -> None:
    """Remover cluster/contexto/usuário k3d-cnpj-intel do kubeconfig padrão do kubectl."""
    try:
        paths = LabPaths.from_root()
        removed = remove_default_kubeconfig(paths)
    except LabError as exc:
        _fail(exc)
    if removed:
        typer.echo(f"Contexto kubectl '{KUBE_CONTEXT}' removido do kubeconfig padrão.")
    else:
        typer.echo(f"Contexto kubectl '{KUBE_CONTEXT}' não encontrado no kubeconfig padrão.")


@app.command("build-image")
def build_image() -> None:
    """Construir e enviar a imagem Airflow customizada para o registry local (localhost:5111)."""
    paths = LabPaths.from_root()
    try:
        tag = build_and_push_image(paths.root)
    except LabError as exc:
        _fail(exc)
    typer.echo(f"Imagem publicada: localhost:5111/cnpj-intel-airflow:{tag}")


@app.command("sync-dags")
def sync_dags() -> None:
    """Atualizar o repositório bare local (.local/git-origin/repo.git) com o HEAD atual em main."""
    paths = LabPaths.from_root()
    try:
        sha = sync_git_bundle(paths.root, paths.git_origin_repo)
    except LabError as exc:
        _fail(exc)
    typer.echo(f"GitDagBundle sincronizado: {paths.git_origin_repo} -> main ({sha})")


@app.command("smoke")
def smoke(
    target: Annotated[
        SmokeTarget,
        typer.Option(
            "--target",
            help=(
                "Alvo do smoke: all, warehouse, airflow, pipeline, backfill, "
                "keda, observability ou argo."
            ),
        ),
    ] = "all",
) -> None:
    """Executar verificações funcionais ponta a ponta no cluster local."""
    paths = LabPaths.from_root()
    try:
        summaries = run_smoke(paths, target=target)
    except LabError as exc:
        _fail(exc)
    for line in summaries:
        typer.echo(f"[PASS] {line}")


@app.command("backfill")
def backfill(
    dag_id: Annotated[
        str,
        typer.Option("--dag-id", help="DAG alvo do backfill nativo no Airflow 3."),
    ] = "cnpj_pipeline",
    from_date: Annotated[
        str,
        typer.Option("--from-date", help="Data inicial inclusiva (YYYY-MM-DD)."),
    ] = "2026-09-01",
    to_date: Annotated[
        str,
        typer.Option("--to-date", help="Data final inclusiva (YYYY-MM-DD)."),
    ] = "2026-10-01",
    reprocess_behavior: Annotated[
        Literal["none", "failed", "completed"],
        typer.Option(
            "--reprocess-behavior",
            help="Comportamento para runs existentes: none, failed ou completed.",
        ),
    ] = "none",
    max_active_runs: Annotated[
        int,
        typer.Option("--max-active-runs", min=1, help="Máximo de DAG runs ativos simultâneos."),
    ] = 1,
    mode: Annotated[
        Literal["demo", "receita"],
        typer.Option("--mode", help="Modo passado em --dag-run-conf: demo ou receita."),
    ] = "demo",
    run_on_latest_version: Annotated[
        bool | None,
        typer.Option(
            "--run-on-latest-version/--no-run-on-latest-version",
            help=(
                "Usar a versão mais recente do DAG Bundle (--run-on-latest-version) "
                "ou manter a versão histórica (--no-run-on-latest-version)."
            ),
        ),
    ] = None,
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run/--no-dry-run", help="Simular backfill sem criar runs."),
    ] = False,
    wait: Annotated[
        bool,
        typer.Option("--wait/--no-wait", help="Aguardar conclusão dos runs criados."),
    ] = True,
) -> None:
    """Disparar backfill nativo do Airflow 3 via `airflow backfill create`."""
    paths = LabPaths.from_root()
    try:
        verify_kubeconfig(paths.kubeconfig)
        summary = run_native_backfill(
            paths,
            dag_id=dag_id,
            from_date=from_date,
            to_date=to_date,
            reprocess_behavior=reprocess_behavior,
            max_active_runs=max_active_runs,
            mode=mode,
            run_on_latest_version=run_on_latest_version,
            dry_run=dry_run,
            wait=wait,
        )
    except LabError as exc:
        _fail(exc)
    typer.echo(summary)


@app.command("tailnet")
def tailnet(
    modules: Annotated[
        str,
        typer.Option(
            "--modules",
            help="Módulos cujas portas serão publicadas (core, all ou lista separada por vírgula).",
        ),
    ] = "core,observability,argo",
    off: Annotated[
        bool,
        typer.Option(
            "--off",
            help="Remover as exposições HTTPS da tailnet em vez de criá-las.",
        ),
    ] = False,
) -> None:
    """Publicar Airflow, WhoDB, Grafana e Prometheus na tailnet via `tailscale serve`."""
    try:
        ports = ports_for_modules(resolve_modules(modules))
        dns_name = tailnet_dns_name()
        if off:
            disable_serve(ports)
            typer.echo("Exposições removidas da tailnet:")
            for label, url in tailnet_urls(ports, dns_name):
                typer.echo(f"- {label}: {url}")
            return
        enable_serve(ports)
    except LabError as exc:
        _fail(exc)

    typer.echo(f"=== Tailnet ({dns_name}) ===")
    for label, url in tailnet_urls(ports, dns_name):
        typer.echo(f"- {label}: {url}")
    typer.echo("\nSenhas locais: `uv run cnpj-lab status --show-passwords`")


def _argocd_admin_password(base: list[str]) -> str | None:
    """Read and decode the initial Argo CD admin password from the cluster secret."""
    proc = run_cmd(
        [
            *base,
            "-n",
            "argocd",
            "get",
            "secret",
            "argocd-initial-admin-secret",
            "-o",
            "jsonpath={.data.password}",
        ],
        check=False,
        timeout=20,
    )
    if proc.returncode != 0:
        return None
    encoded = (proc.stdout or "").strip()
    if not encoded:
        return None
    try:
        return base64.b64decode(encoded).decode("utf-8")
    except (ValueError, UnicodeDecodeError):
        return None


@app.command("status")
def status(
    show_passwords: Annotated[
        bool,
        typer.Option(
            "--show-passwords",
            help="Exibir valores das senhas locais de .local/secrets.",
        ),
    ] = False,
) -> None:
    """Exibir nós, pods, URLs locais, consumo e arquivos de senha em .local/secrets."""
    paths = LabPaths.from_root()
    try:
        verify_kubeconfig(paths.kubeconfig)
    except LabError as exc:
        _fail(exc)

    base = ["kubectl", "--kubeconfig", str(paths.kubeconfig), "--context", KUBE_CONTEXT]

    nodes = run_cmd([*base, "get", "nodes", "-o", "wide"], check=False, timeout=20)
    typer.echo("=== Nodes ===")
    typer.echo((nodes.stdout or nodes.stderr or "").strip())

    pods = run_cmd([*base, "get", "pods", "-A", "-o", "wide"], check=False, timeout=20)
    typer.echo("\n=== Pods ===")
    typer.echo((pods.stdout or pods.stderr or "").strip())

    top_nodes = run_cmd([*base, "top", "nodes"], check=False, timeout=15)
    if top_nodes.returncode == 0 and top_nodes.stdout:
        typer.echo("\n=== Resource Usage (Nodes) ===")
        typer.echo(top_nodes.stdout.strip())

    top_pods = run_cmd([*base, "top", "pods", "-A"], check=False, timeout=15)
    if top_pods.returncode == 0 and top_pods.stdout:
        typer.echo("\n=== Resource Usage (Pods) ===")
        typer.echo(top_pods.stdout.strip())

    typer.echo("\n=== Local URLs ===")
    for label, url in LOCAL_URLS:
        typer.echo(f"- {label}: {url}")

    typer.echo("\n=== Local Secrets ===")
    if not paths.secrets_dir.is_dir():
        typer.echo(f"(none generated yet under {paths.secrets_dir})")
    else:
        assert_no_symlinks(paths.local_dir, paths.secrets_dir)
        for name in SECRET_GENERATORS:
            secret_file = paths.secrets_dir / name
            if secret_file.is_file():
                assert_no_symlinks(secret_file)
                if show_passwords:
                    value = secret_file.read_text(encoding="utf-8").strip()
                    typer.echo(f"- {name} ({secret_file}): {value}")
                else:
                    typer.echo(f"- {name}: {secret_file}")

    typer.echo("\n=== Argo CD ===")
    typer.echo("- Argo CD UI: http://127.0.0.1:18443 (usuário admin)")
    argocd_password = _argocd_admin_password(base)
    if argocd_password is None:
        typer.echo("- argocd-initial-admin-secret: indisponível")
    elif show_passwords:
        typer.echo(f"- argocd-initial-admin-secret: {argocd_password}")
    else:
        typer.echo(
            "- argocd-initial-admin-secret: (oculta; use `cnpj-lab status --show-passwords`)"
        )


if __name__ == "__main__":
    app()
