# CNPJ Intel

Pipeline local que lê um mês da base aberta de CNPJ da Receita Federal e grava um mart de mercado em Parquet/PostgreSQL, orquestrado com **Apache Airflow 3.4.0** em um cluster **k3d** na sua máquina. É o laboratório do curso *Engenharia de Dados: Orquestração em Escala com Kubernetes* (Alura).

O repositório roda igual em **Linux** e em **Windows (WSL2 + Docker Desktop)**. Todo comando local passa por duas CLIs em Python (`cnpj-intel` e `cnpj-lab`), então você não escreve shell script para operar a stack.

## Comece por aqui

- [`DESIGN.md`](DESIGN.md) — arquitetura, decisões e o porquê de cada peça da stack.
- [`GUIA.md`](GUIA.md) — passo a passo em 6 aulas, do cluster ao KEDA.
- [`EVIDENCE/screenshots/`](EVIDENCE/screenshots/) — capturas do laboratório em execução.
- **Branches progressivas (`aula-01`..`aula-06`) e roadmap:** cada aula possui uma branch independente e funcional (`aula-01` a `aula-06`) organizada no [GitHub Project](https://github.com/users/1cadumagalhaes/projects/1) para você acompanhar a evolução passo a passo.

## Requisitos

- **Python 3.13** (`>=3.13,<3.14`) e **`uv`** — o `uv` baixa o interpretador e instala as dependências.
- **Docker** (daemon rodando), **`k3d` v5.9.0**, **`kubectl`** e **`helm`**.
- Em Windows, **WSL2 com Docker Desktop** e o clone **dentro do filesystem nativo** do WSL2 (`ext4`), nunca em `/mnt/c`.

O `uv run cnpj-lab preflight` verifica tudo isso para você:

- se o clone está em `ext4` e não em `/mnt/c`;
- se `docker`, `k3d`, `kubectl` e `helm` são binários Linux (rejeita `.exe` expostos por interop no `PATH`);
- memória do daemon Docker, com a recomendação de `.wslconfig` (`memory=8GB`);
- limites de `inotify` e as portas locais livres.

Se algo faltar, instale tudo pelo próprio repositório: `bash tools/wsl/install-all.sh`
(ou audite sem alterar nada com `bash tools/wsl/install-all.sh --check-only`).

## Primeiro uso

```bash
make setup                 # uv sync --all-groups
uv run cnpj-lab preflight  # diagnóstico do ambiente (Linux e WSL2)
uv run cnpj-lab up         # sobe o cluster k3d e a stack core
uv run cnpj-lab status     # nodes, pods, uso de memória, URLs e caminhos dos segredos
uv run cnpj-lab smoke --target all
```

Para derrubar tudo — cluster, registry e artefatos locais — use `uv run cnpj-lab down`.

## Acesso local e GitOps (Argo CD)

Com o laboratório no ar (`uv run cnpj-lab up --modules all`), os serviços ficam expostos em `127.0.0.1`:

| Serviço | URL local | Observações |
|---|---|---|
| Airflow 3 UI / API | `http://127.0.0.1:18080` | usuário `admin` |
| WhoDB | `http://127.0.0.1:18081` | perfis `warehouse`, `airflow`, `keda_queue` |
| Grafana | `http://127.0.0.1:13000` | usuário `admin`; dashboards `/d/cnpj-demo`, `/d/airflow-health`, `/d/kubernetes-health` e `/d/postgres-health` |
| Prometheus | `http://127.0.0.1:19090` | métricas e regras de alerta |
| Argo CD UI | `http://127.0.0.1:18443` | usuário `admin`; senha inicial no Secret `argocd/argocd-initial-admin-secret` |
| Argo Workflows UI | `http://127.0.0.1:12746` | sem login (`--auth-mode=server --secure=false`, HTTP local) |
| Registry OCI local | `127.0.0.1:5111` | imagens do lab |

```bash
uv run cnpj-lab status                     # pods, consumo, URLs e caminhos das senhas
uv run cnpj-lab status --show-passwords    # imprime também as senhas locais e a do admin do Argo CD
uv run cnpj-lab tailnet                    # publica core + observability + Argo (18443, 12746) via `tailscale serve`
uv run cnpj-lab smoke --target argo        # valida Argo CD (18443), Argo Workflows UI (12746), Applications e Workflow
```

### Observabilidade do PostgreSQL

O `postgres-exporter` (`v0.17.1`, `quay.io/prometheuscommunity/postgres-exporter`, PSS `restricted`) roda em `monitoring`, scrapeado pelo Prometheus em `postgres-exporter.monitoring.svc:9187` e autenticado pelo Secret `monitoring/postgres-exporter-auth` (`dsn` derivado de `postgres-password`).

- Alertas em `cnpj-platform`: `PostgresExporterDown` (`critical`) e `PostgresConnectionsHigh` (`warning`).
- Dashboard `/d/postgres-health` — **PostgreSQL — Saúde & Warehouse** (USE + tamanho e saúde por banco).

### GitOps com Argo CD (App-of-Apps)

O Argo CD `v3.6.4` é instalado no namespace `argocd` e se autogere pelo Git (App-of-Apps):

- `infra/argo/argocd-ui.yaml` — ConfigMap `argocd-cmd-params-cm` (`server.insecure: "true"`) e Service `argocd-ui` (`LoadBalancer`, `8443 → 8080`), publicado em `127.0.0.1:18443` pelo mapeamento `18443:8443` do `infra/k3d/cluster.yaml`.
- `infra/argo/workflows-install/kustomization.yaml` + `infra/argo/argo-workflows-ui.yaml` — patch no `Deployment/argo-server` (`--auth-mode=server --secure=false` e `readinessProbe.httpGet.scheme: HTTP`) e Service `argo-workflows-ui` (`LoadBalancer`, `2746 → 2746`), publicado em `127.0.0.1:12746`. Quem já subiu o cluster na Aula 5 deve recriá-lo (`uv run cnpj-lab down && uv run cnpj-lab up --modules all`) para abrir a porta `12746` no loadbalancer do `k3d` (ou usar `kubectl -n argo port-forward svc/argo-workflows-ui 12746:2746`).
- `infra/argo/root-app.yaml` — Application `cnpj-platform` que sincroniza o diretório `infra/argo/apps` do branch corrente.
- `infra/argo/apps/project.yaml` — AppProject `cnpj-intel` com os repositórios (Git + charts Helm) e namespaces permitidos.
- `infra/argo/apps/{warehouse,airflow,monitoring,grafana,demo}.yaml` — Applications filhas por sync-wave: `0` (`cnpj-warehouse`), `1` (`cnpj-airflow`, `cnpj-monitoring`, `cnpj-grafana`) e `2` (`cnpj-argo-demo`).

O `migrateDatabaseJob` do Airflow é anotado como hook `Sync` com `BeforeHookCreation`, então cada sync do Argo CD recria o Job de migração em vez de falhar por imutabilidade.

O `Makefile` é fino, só embrulha as CLIs: `setup`, `lint`, `fmt`, `typecheck`, `test`, `lock`, `check`, `lab-preflight`, `lab-up`, `lab-down`, `lab-smoke`, `lab-status` e `lab-sync-dags`. O `kubeconfig` é isolado em `.local/k3d/kubeconfig`, contexto `k3d-cnpj-intel`: seu `~/.kube/config` não é tocado.

## Stack

**Cluster local**

- **`k3d` v5.9.0** com `rancher/k3s:v1.37.3-k3s1`: 1 server + 1 agent, `--disable=traefik` e um registry OCI local em `127.0.0.1:5111`.

**Dados**

- **PostgreSQL `17.6-alpine`** único em `postgres.data.svc.cluster.local:5432`, hospedando 3 bancos e roles isolados: `airflow` (metastore), `warehouse` (camadas do dbt) e `keda_queue` (fila de validação).
- **WhoDB `0.142.0`** como interface SQL no navegador, já pré-configurada via Secret (`WHODB_POSTGRES`) com os três perfis.
- **dbt Fusion `2.0.18`** (GA, binário Rust em `/usr/local/bin/dbt`), com `+static_analysis: strict` e `+store_failures: true`: **9 modelos** (5 staging → 2 intermediate → 2 marts) e **42 testes**.

**Orquestração**

- **Apache Airflow `3.4.0`** (`slim`) via Helm Chart `1.22.0`, com `KubernetesExecutor` e `SimpleAuthManager`.
- **Astronomer Cosmos `1.16.0`** em `ExecutionMode.WATCHER`: um pod executa o `dbt build` e sensores deferrable acompanham modelo por modelo.
- **DAG Bundles**: `LocalDagBundle` é o padrão no dia a dia; o overlay [`infra/airflow/values-git-bundle.yaml`](infra/airflow/values-git-bundle.yaml) troca para `GitDagBundle` via `dagProcessor.dagBundleConfigList`, com `dag_bundle_storage_path: /opt/airflow/dag_bundles` e `rerun_with_latest_version=False`.
- **Backfill nativo do Airflow 3** (`schedule="@monthly"`), disparado por `uv run cnpj-lab backfill`.
- **Assets do Airflow 3**: `cnpj_pipeline` publica `CNPJ_MART_ASSET`, que agenda `cnpj_mart_metrics`.

**Escala, observabilidade e GitOps**

- **KEDA `2.17.2`** escalando workers a partir da fila no PostgreSQL.
- **Prometheus `v2.55.1`** + **Grafana `11.6.0`** (chart `8.11.3`), scrapeando `airflow-statsd`, `kube-state-metrics` (`kube-state-metrics.monitoring.svc:8080`) e o kubelet via proxy do API server (`kubernetes-kubelet-resource`), com alertas de CNPJ, de import de DAG e de `OOMKilled`. Três dashboards: CNPJ Mart (`/d/cnpj-demo`), **Airflow — Saúde & Execução** (`/d/airflow-health`) e **Kubernetes — Saúde do Cluster** (`/d/kubernetes-health`).
- **Argo CD `v3.6.4`** com UI em `http://127.0.0.1:18443` e GitOps App-of-Apps (`infra/argo/root-app.yaml` → `infra/argo/apps`) + **Argo Workflows `v4.1.7`** com Web UI sem login em `http://127.0.0.1:12746`.

## DAGs

Cinco DAGs, todas escritas só com o Task SDK (`@dag` / `@task` / `@task.kubernetes`):

| DAG | Para que serve |
|---|---|
| `synthetic_smoke` | smoke determinístico do `KubernetesExecutor` |
| `git_bundle_smoke` | prova o `GitDagBundle` e o import do pacote `cnpj_intel` na imagem |
| `cnpj_pipeline` | mapeamento dinâmico do mês → `DbtTaskGroup` (Cosmos WATCHER) → `publish_mart_asset` |
| `cnpj_mart_metrics` | agendada pelo Asset, emite as métricas do mart |
| `cnpj_isolated_audit` | `@task.kubernetes` em imagem `python:3.13-slim` isolada |

Em `dags/erros/` ficam cinco DAGs didáticas de diagnóstico, todas pausadas por padrão e sem schedule:

| DAG | Falha simulada | Como observar |
|---|---|---|
| `diagnostico_oom` | aloca blocos de 8 MiB até estourar `limits.memory=64Mi` | `OOMKilled` no `kubectl describe pod`, exit code 137 e alerta `KubernetesContainerOomKilled` |
| `diagnostico_erro_codigo` | schema drift em `Estabelecimentos0.zip` (`retries=1` e `on_failure_callback`) | task `failed` após retry e log seguro só com IDs/tipo da exceção; `corrigir_dados=True` conclui com sucesso |
| `diagnostico_timeout` | consulta lenta de 45s contra `execution_timeout=15s` | `AirflowTaskTimeout` imediato (`retries=0`); `duracao_segundos=5` conclui dentro do limite |
| `diagnostico_pod_k8s` | imagem `cnpj-intel-imagem-inexistente:v999` inexistente | `ImagePullBackOff`/`ErrImagePull` e falha após `startup_timeout_seconds=45` |
| `diagnostico_import_error` | import de módulo inexistente no parsing, só quando `CNPJ_SIMULAR_IMPORT_ERROR=1` | DAG some da UI e o erro aparece em `import_errors`/`AirflowDagImportErrors` |

As duas DAGs que sobem Pods usam `on_finish_action="keep_pod"`. Para ligar e desligar o erro de import no Dag Processor:

```bash
kubectl -n airflow set env deploy/airflow-dag-processor CNPJ_SIMULAR_IMPORT_ERROR=1
kubectl -n airflow set env deploy/airflow-dag-processor CNPJ_SIMULAR_IMPORT_ERROR-
```

## Portas em `127.0.0.1`

| Serviço | URL |
|---|---|
| Airflow 3 (UI e API) | <http://127.0.0.1:18080> |
| WhoDB (SQL) | <http://127.0.0.1:18081> |
| Grafana | <http://127.0.0.1:13000/d/cnpj-demo> (também `/d/airflow-health` e `/d/kubernetes-health`) |
| Prometheus | <http://127.0.0.1:19090> |
| Argo CD UI | <http://127.0.0.1:18443> |
| Argo Workflows UI | <http://127.0.0.1:12746> |
| Registry OCI local | `127.0.0.1:5111` |

As senhas geradas ficam em `.local/secrets/` com permissão `0600`. O `cnpj-lab status` mostra os caminhos.

## Qualidade e estado medido

```bash
make check                          # ruff check + ruff format --check + ty check + pytest + uv lock --check
uv run cnpj-lab smoke --target all
```

Na última medição, `make check` sai com código `0` (`100 passed`) e `uv run cnpj-lab smoke --target all` sai com `0`, com **7/7 PASS** — incluindo o backfill nativo de `2026-09` a `2026-10`. A stack viva ocupa **4423Mi** de RAM (cerca de 4,3 GiB) somando os 2 nodes do k3d.

As 6 capturas do laboratório em execução estão em [`EVIDENCE/screenshots/`](EVIDENCE/screenshots/): DAGs, grafo, assets, backfills, dashboard do Grafana e um `SELECT` no mart pelo WhoDB.

## O que não vai para o Git

`.local/` guarda os ZIPs baixados, os dados materializados, o `kubeconfig` do cluster e os segredos gerados. Nada disso deve ser publicado — o `.gitignore` já cobre esses caminhos.
