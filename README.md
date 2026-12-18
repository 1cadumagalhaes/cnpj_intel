# CNPJ Intel — Orquestração de Dados em Escala com Kubernetes

Repositório incremental do projeto **CNPJ Intel** — pipeline de dados públicos da Receita Federal (Estabelecimentos, Empresas, CNAEs, Municípios e Naturezas Jurídicas) construído passo a passo em **6 aulas progressivas** com **Python (`uv`)**, **PostgreSQL 17 + WhoDB**, **dbt Fusion (`dbt-fusion`)**, **Apache Airflow 3.4 + Astronomer Cosmos (`WATCHER`)**, **Kubernetes (`k3d`)**, **Prometheus + Grafana**, **Argo CD / Argo Workflows** e **KEDA**.

## Como acompanhar a progressão

Cada branch `aula-01` .. `aula-06` representa o estado completo e validado do projeto ao final da respectiva aula, encadeada via Pull Requests (`aula-01` → `main`, `aula-02` → `aula-01`, …, `aula-06` → `aula-05`):

| Branch | Etapa | Foco técnico |
|---|---|---|
| `main` | Bootstrap | Visão geral, `.gitignore`, `.gitattributes` e roteiro do projeto |
| `aula-01` | Aula 1 | Pacote Python `cnpj_intel` (`uv`, Ruff `AIR3`, `ty`, `pytest`), ingestão streaming PostgreSQL e DAG TaskFlow inicial |
| `aula-02` | Aula 2 | Cluster `k3d`, CLI `cnpj-lab` (paridade Linux + WSL2), `fundamentals` (PSS `restricted`, `OOMKilled`, Quota) e `warehouse` (`PostgreSQL 17` + `WhoDB`) |
| `aula-03` | Aula 3 | `Dockerfile` multi-stage (`uv` + `dbt-fusion` + Airflow 3.4 slim), projeto `dbt/`, Helm Chart `1.22.0`, `KubernetesExecutor` e DAG Bundles (`LocalDagBundle` / `GitDagBundle`) |
| `aula-04` | Aula 4 | Escala e resiliência: DTM (`expand`), `Cosmos WATCHER`, perfis K8s (`LIGHT`/`MEDIUM`/`HEAVY`), `@task.kubernetes` (`cnpj_isolated_audit`), testes singulares dbt e Backfill nativo Airflow 3 |
| `aula-05` | Aula 5 | `Asset` (`CNPJ_MART_ASSET` → `cnpj_mart_metrics`), observabilidade (`Prometheus`, `kube-state-metrics`, `postgres-exporter`, `Grafana` com 4 dashboards + alertas), CI completo e GitOps com Argo CD (UI em `18443` e App-of-Apps) |
| `aula-06` | Aula 6 | Argo Workflows (`workflow-smoke.yaml` + RBAC), autoscaling orientado a eventos com KEDA (`0 → 2 → 0` em `keda_queue`) e documentação consolidada (`DESIGN.md` e `GUIA.md`) |

## Pré-requisitos locais (Linux e Windows WSL2)

- Python 3.13 + [`uv`](https://docs.astral.sh/uv/)
- Docker Engine (Linux) ou Docker Desktop integrado ao Ubuntu no WSL2 (projeto clonado no filesystem Linux `ext4`, nunca em `/mnt/c`)
- `kubectl`, `helm`, `k3d` v5.9+ (nas branches `aula-02` em diante; use `uv run cnpj-lab preflight` para diagnosticar seu ambiente; instale as ferramentas Linux com `bash tools/wsl/install-all.sh`)

Consulte as **Issues**, **Milestones**, **Pull Requests** encadeados e o **GitHub Project** deste repositório para acompanhar cada entrega.

## Acesso local e GitOps (Aula 5)

Com o laboratório no ar (`uv run cnpj-lab up --modules core,observability,argo`), os serviços ficam expostos em `127.0.0.1`:

| Serviço | URL local | Observações |
|---|---|---|
| Airflow 3 UI / API | `http://127.0.0.1:18080` | usuário `admin` |
| WhoDB | `http://127.0.0.1:18081` | perfis `warehouse`, `airflow`, `keda_queue` |
| Grafana | `http://127.0.0.1:13000` | usuário `admin`; dashboards `/d/cnpj-demo`, `/d/airflow-health`, `/d/kubernetes-health` e `/d/postgres-health` |
| Prometheus | `http://127.0.0.1:19090` | métricas e regras de alerta |
| Argo CD UI | `http://127.0.0.1:18443` | usuário `admin`; senha inicial no Secret `argocd/argocd-initial-admin-secret` |
| Registry OCI local | `127.0.0.1:5111` | imagens do lab |

```bash
uv run cnpj-lab status                     # pods, consumo, URLs e caminhos das senhas
uv run cnpj-lab status --show-passwords    # imprime também as senhas locais e a do admin do Argo CD
uv run cnpj-lab tailnet                    # publica core + observability + Argo CD UI (18443) via `tailscale serve`
uv run cnpj-lab smoke --target argo        # valida /healthz, /api/version e as Applications do App-of-Apps
```

### Observabilidade do PostgreSQL

O `postgres-exporter` (`v0.17.1`, `quay.io/prometheuscommunity/postgres-exporter`, PSS `restricted`) roda em `monitoring`, scrapeado pelo Prometheus em `postgres-exporter.monitoring.svc:9187` e autenticado pelo Secret `monitoring/postgres-exporter-auth` (`dsn` derivado de `postgres-password`).

- Alertas em `cnpj-platform`: `PostgresExporterDown` (`critical`) e `PostgresConnectionsHigh` (`warning`).
- Dashboard `/d/postgres-health` — **PostgreSQL — Saúde & Warehouse** (USE + tamanho e saúde por banco).

### DAGs de diagnóstico de erros (`dags/erros/`)

A pasta `dags/erros/` reúne cinco DAGs didáticas (todas com `schedule=None`, `catchup=False`, `is_paused_upon_creation=True` e a tag `diagnostico`) para reproduzir falhas comuns no Kubernetes e no Airflow:

| DAG | Falha simulada | Como observar |
|---|---|---|
| `diagnostico_oom` | aloca blocos de 8 MiB até estourar `limits.memory=64Mi` | `OOMKilled` no `kubectl describe pod`, exit code 137 e alerta `KubernetesContainerOomKilled` |
| `diagnostico_erro_codigo` | schema drift em `Estabelecimentos0.zip` (`retries=1` e `on_failure_callback`) | task `failed` após retry e log seguro só com IDs/tipo da exceção; `corrigir_dados=True` conclui com sucesso |
| `diagnostico_timeout` | consulta lenta de 45s contra `execution_timeout=15s` | `AirflowTaskTimeout` imediato (`retries=0`); `duracao_segundos=5` conclui dentro do limite |
| `diagnostico_pod_k8s` | imagem `cnpj-intel-imagem-inexistente:v999` inexistente | `ImagePullBackOff`/`ErrImagePull` e falha após `startup_timeout_seconds=45` |
| `diagnostico_import_error` | import de módulo inexistente no parsing, só quando `CNPJ_SIMULAR_IMPORT_ERROR=1` | DAG some da UI e o erro aparece em `import_errors`/`AirflowDagImportErrors` |

As duas DAGs que sobem Pods usam `on_finish_action="keep_pod"` para preservar o pod e permitir o `kubectl describe`. Para ligar e desligar o erro de import no Dag Processor:

```bash
kubectl -n airflow set env deploy/airflow-dag-processor CNPJ_SIMULAR_IMPORT_ERROR=1
kubectl -n airflow set env deploy/airflow-dag-processor CNPJ_SIMULAR_IMPORT_ERROR-
```

### GitOps com Argo CD (App-of-Apps)

O Argo CD `v3.6.4` é instalado no namespace `argocd` e desenhado para se autogerenciar a partir do Git:

- `infra/argo/argocd-ui.yaml` — ConfigMap `argocd-cmd-params-cm` (`server.insecure: "true"`) e Service `argocd-ui` (`LoadBalancer`, `8443 → 8080`), publicado em `127.0.0.1:18443` pelo mapeamento `18443:8443` do `infra/k3d/cluster.yaml`.
- `infra/argo/root-app.yaml` — Application `cnpj-platform` (App-of-Apps) que sincroniza o diretório `infra/argo/apps` do branch corrente.
- `infra/argo/apps/project.yaml` — AppProject `cnpj-intel` com os repositórios (Git + charts Helm) e namespaces permitidos.
- `infra/argo/apps/{warehouse,airflow,monitoring,grafana,demo}.yaml` — Applications filhas por sync-wave: `0` (`cnpj-warehouse`), `1` (`cnpj-airflow`, `cnpj-monitoring`, `cnpj-grafana`) e `2` (`cnpj-argo-demo`).

O `migrateDatabaseJob` do Airflow é anotado como hook `Sync` com `BeforeHookCreation`, então cada sync do Argo CD recria o Job de migração em vez de falhar por imutabilidade.
