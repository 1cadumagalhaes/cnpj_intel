# Guia de Arquitetura e Decisões — Projeto CNPJ Intel
> Curso Alura: *Engenharia de Dados: Orquestração em Escala com Kubernetes*
> Status: Arquitetura definida e implementada (Linux + Windows WSL2/Docker Desktop).

## 1. Objetivo e Princípios do Projeto
- **Domínio de dados:** Dados Públicos de CNPJ da Receita Federal (Estabelecimentos, Empresas, CNAEs, Municípios, Naturezas Jurídicas).
  - Modo **`demo`** (padrão para aula, 100% offline/determinístico): gera 9 ZIPs no formato exato da Receita (`latin-1`, `;`), com **2.000 estabelecimentos** e **1.002 registros de empresas** (incluindo casos reais de borda: zeros à esquerda, duplicatas com e sem conflito `00000001`/`00000002`, `UF="EX"`/vazia, datas vazias, situações `02`/`08`/`04`).
  - Modo **`receita`**: ingestão streaming real da Receita Federal via WebDAV (`httpx` + retry/backoff + validação de tamanho/CRC-32), sem persistir PII (projeção estrita de colunas não-PII).
- **Paridade Linux + Windows (WSL2 + Docker Desktop):**
  - Nenhum shell script de automação no repositório. Toda operação local passa pela CLI Python **`cnpj-lab`** (Typer) via `uv`, com `Makefile` fino.
  - `.gitattributes` força `eol=lf`. `cnpj-lab preflight` detecta WSL2 automaticamente, bloqueia clone em `/mnt/c` (exige filesystem `ext4` nativo do WSL2), rejeita executáveis `.exe` via interop no PATH, valida memória do daemon Docker (orientando `.wslconfig`), `inotify` e portas livres.
- **Qualidade e Segurança (padrão produção em escala local):**
  - Python 3.13 gerenciado exclusivamente por **`uv`** + **`Ruff`** (incluindo regras `AIR3`) + **`ty`** + **`pytest`** (`make check`) + CI em `.github/workflows/ci.yml`.
  - Imagens OCI pinadas por digest (`@sha256:...`), `PodSecurity` `restricted` nos namespaces de workload (`data`, `cnpj-intel`, `monitoring`, `argo-demo`), `ResourceQuota` + `LimitRange`, `readOnlyRootFilesystem: true`, `runAsNonRoot: true`, `seccompProfile: RuntimeDefault`, zero segredos no Git (`.local/secrets` com permissão `0600`).
  - Zero referências internas do material de curso (identificadores, caminhos e nomes de workflow do ambiente original eliminados).

---

## 2. Stack e Decisões Arquiteturais (o que mudou e o porquê)

| Componente | Decisão Atual | Por que foi escolhido |
|---|---|---|
| **Kubernetes local** | **`k3d` v5.9.0** (`rancher/k3s:v1.37.3-k3s1`, 1 server + 1 agent, `--disable=traefik`) | Substitui `kind`. Traz `metrics-server` + `ServiceLB` nativos (sem `kubectl port-forward` manual), registry OCI local (`k3d-cnpj-registry.localhost:5111`) e instalação simples no Windows/WSL2 (`winget`/`scoop`/script). |
| **Banco unificado** | **PostgreSQL 17.6-alpine** único no namespace `data` (`postgres.data.svc.cluster.local:5432`) | Substitui Postgres interno do Airflow + Postgres do KEDA + DuckDB. Uma única instância hospeda **3 bancos e roles isolados**: `airflow` (metastore), `warehouse` (camadas `raw`, `staging`, `intermediate`, `marts`, `dbt_test__audit`) e `keda_queue` (`validation_jobs`). Economiza RAM no laptop e ensina separação lógica real. |
| **Interface SQL** | **`WhoDB` 0.142.0** (Go, namespace `data`, `http://127.0.0.1:18081`) | Interface web moderna e leve (PSS `restricted`), já pré-configurada via Secret (`WHODB_POSTGRES`) com os perfis `warehouse`, `airflow` e `keda_queue` para rodar `SELECT`s ao vivo em aula. |
| **Ingestão Python** | **`cnpj_intel`** (`psycopg` `COPY FROM STDIN` + `httpx` + `Typer`) | DuckDB removido. Cada archive ZIP é validado em streaming (ZIP único sem path traversal, tamanho + CRC-32, `CsvParseError` sem vazar PII) e gravado em `raw.*` de forma atômica e idempotente (`TEMP TABLE` + `COPY` + `DELETE`/`INSERT` por `(compet_month, source_file)` + `pg_advisory_xact_lock` no DDL). |
| **Transformação SQL** | **dbt Fusion `2.0.0-preview.175`** (binário Rust `/usr/local/bin/dbt`, **não** `dbt-core` Python) | Instalado em build multi-stage no `Dockerfile` junto com `uv`. `+static_analysis: strict` + `+store_failures: true`, 9 modelos (`5 stg` → `2 int` → `2 marts`), 42 testes (schema + 3 singulares de reconciliação), particionados por `compet_month`. |
| **Orquestração** | **Apache Airflow `3.4.0` (`slim`)** + Helm Chart `1.22.0` + `KubernetesExecutor` + `SimpleAuthManager` | `airflow-api-server`, `scheduler`, `dag-processor`, `triggerer` e `statsd` enxutos (~1,25 GiB requests). Credenciais em `airflow-admin-auth` Secret copiado para `emptyDir` gravável (`chmod 600`). |
| **dbt no Airflow** | **Astronomer Cosmos `1.16.0`** em **`ExecutionMode.WATCHER`** (`InvocationMode.SUBPROCESS`) | Um único pod produtor (`MEDIUM`: 250m/512Mi) executa `dbt build` com `--log-format json`; cada modelo aparece como task individual (`DbtRunWatcherOperator`, `LIGHT`: 100m/256Mi, sensores deferrable no Triggerer) + `dbt_test` ao final. Evita explosão de 15 pods pesados em paralelo sem perder observabilidade por modelo na UI. |
| **Autoria de DAGs** | **100% Task SDK decorators** (`@dag`, `@task`, `@task.kubernetes`, `Asset`, `Param`) | Zero `with DAG(...)`, zero `sys.path.insert`. Perfis K8s centralizados em `src/cnpj_intel/k8s.py` (`LIGHT`, `MEDIUM`, `HEAVY` + `dbt_executor_config`). |
| **DAG Bundles (Airflow 3)** | **`LocalDagBundle`** (padrão dev) + overlay **`GitDagBundle`** (`values-git-bundle.yaml`), ambos declarados em **`dagProcessor.dagBundleConfigList`** nativo do chart `1.22.0` (schema validado por `helm template` + `kubeconform`) | Substitui o `git-sync` sidecar legado. O bundle Git usa `refresh_interval: 30` e `view_url_template` apontando para `{version}/{subdir}` do repositório, então a UI leva ao commit exato. `dag_bundle_storage_path: /opt/airflow/dag_bundles` com `emptyDir` `1Gi`, montado tanto no `dag-processor` quanto nos workers do `KubernetesExecutor` (o pod de task lê o mesmo bundle da DAG que o agendou). `cnpj_pipeline` declara `rerun_with_latest_version=False` e `cnpj-lab backfill` aceita `--run-on-latest-version / --no-run-on-latest-version` para escolher entre reproduzir a versão histórica ou a mais recente. Regressão garantida por `tests/test_helm_render.py` (`8 passed`), que renderiza os dois overlays. **Importante para o roteiro:** o DAG Bundle versiona a topologia (`dags/`); a biblioteca `cnpj_intel` e o projeto `dbt/` ficam imutáveis na imagem OCI. |
| **Backfill nativo** | **Airflow 3 Backfill** (`airflow backfill create` / UI / `cnpj-lab backfill`) | `cnpj_pipeline` usa `schedule="@monthly"`, `catchup=False`, `max_active_runs=1` (evita corrida de DDL `DROP/CREATE` do dbt em paralelo; DTM interno segue paralelo com `max_active_tis_per_dag=2`). Quando `params["month"]` está vazio, deriva `compet_month` da `data_interval_start`/`logical_date`, permitindo backfill nativo multi-mês (`2026-09`, `2026-10`, `2026-11` coexistindo em `marts.*`). |
| **Assets & Métricas** | **Airflow 3 `Asset`** (`postgres://postgres.data.svc.cluster.local:5432/warehouse/marts/fct_mercado_cnpj`) | Substitui o antigo CronJob inseguro com `hostPath`. `cnpj_pipeline` publica o Asset ao validar o mart; `cnpj_mart_metrics` agenda automaticamente pelo Asset e envia gauges via UDP para `airflow-statsd:9125` → Prometheus → Grafana. |
| **Autoscaling** | **KEDA `2.17.2`** com scaler PostgreSQL (`keda_queue.validation_jobs`) | Escala `keda-signal-worker` de `0 → 2 → 0` pods usando `FOR UPDATE SKIP LOCKED` no Postgres unificado (sem banco duplicado). |
| **Observabilidade** | **Prometheus `v2.55.1`** + **Grafana `11.6.0`** (chart `8.11.3`) | Scrape em `airflow-statsd.airflow.svc:9102`, em `kube-state-metrics.monitoring.svc:8080` e em `kubernetes-kubelet-resource` (proxy do API server em `/metrics/resource`). Regras de alerta com `runbook_url`/`dashboard_url`, incluindo `AirflowDagImportErrors` e `KubernetesContainerOomKilled`. Três dashboards provisionados: `cnpj-demo`, `airflow-health` e `kubernetes-health`. |
| **GitOps & Workflows** | **Argo CD `v3.6.4`** + **Argo Workflows `v4.1.7`** | `infra/argo/workflows-install/kustomization.yaml` pinado por commit SHA + digests; RBAC dedicado `cnpj-workflow-executor`; workflow smoke seguro com `seccompProfile: RuntimeDefault`. |

---

## 3. Portas Locais (expostas via ServiceLB do k3d em `127.0.0.1`)
- **Airflow 3 UI / API:** `http://127.0.0.1:18080` (usuário `admin`, senha em `.local/secrets/airflow-admin-password`)
- **WhoDB (SQL UI):** `http://127.0.0.1:18081` (perfis `warehouse`, `airflow`, `keda_queue` já carregados)
- **Grafana:** `http://127.0.0.1:13000` (usuário `admin`, senha em `.local/secrets/grafana-admin-password`) com três dashboards: CNPJ Mart `/d/cnpj-demo`, Airflow — Saúde & Execução `/d/airflow-health` e Kubernetes — Saúde do Cluster `/d/kubernetes-health`
- **Prometheus:** `http://127.0.0.1:19090`
- **Registry OCI local:** `127.0.0.1:5111` (no host) / `k3d-cnpj-registry.localhost:5000` (espelho interno do k3s)
- **Kubeconfig isolado:** `.local/k3d/kubeconfig` (contexto `k3d-cnpj-intel` — não polui `~/.kube/config`)

---

## 4. Mapa de Arquivos e Comandos

```text
├── Dockerfile                       # Multi-stage: uv 0.13.0 + dbt-fusion 2.0.0-preview.175 + airflow:slim-3.4.0
├── Makefile                         # Targets finos: setup, lint, fmt, typecheck, test, lock, check, lab-preflight, lab-up, lab-down, lab-smoke, lab-status, lab-sync-dags
├── pyproject.toml & uv.lock         # Deps Python 3.13 + Ruff (AIR3) + ty + pytest
├── .github/workflows/ci.yml         # CI: make check + dbt parse + helm template/kubeconform + docker build
├── src/cnpj_intel/
│   ├── sources.py                   # Seed determinístico demo + descoberta/download WebDAV Receita (httpx)
│   ├── db.py                        # DSN, timeouts, advisory lock transacional do projeto, DDL raw/staging/intermediate/marts
│   ├── ingest.py                    # Validação streaming ZIP/CRC-32, projeção sem PII, COPY atômico
│   ├── k8s.py                       # Perfis LIGHT / MEDIUM / HEAVY + dbt_executor_config()
│   ├── cli.py                       # CLI `cnpj-intel`: seed-demo, discover, load, status
│   └── lab/                         # CLI `cnpj-lab`: preflight, up, down, build-image, sync-dags, backfill, smoke, status
├── dbt/                             # Projeto dbt Fusion (+static_analysis: strict, +store_failures: true)
│   └── models/{staging,intermediate,marts}/ + tests/
├── dags/                            # 5 DAGs 100% decorators Airflow 3 Task SDK
│   ├── synthetic_smoke.py           # Smoke determinístico do KubernetesExecutor
│   ├── git_bundle_smoke.py          # Prova de GitDagBundle + import do pacote `cnpj_intel` da imagem
│   ├── cnpj_pipeline.py             # resolve_sources -> load_raw_archive.expand() -> DbtTaskGroup(WATCHER) -> publish_mart_asset
│   ├── cnpj_mart_metrics.py         # Agendada por Asset -> emite gauges StatsD
│   └── cnpj_isolated_audit.py       # @task.kubernetes em imagem python:3.13-slim isolada
├── infra/
│   ├── k3d/cluster.yaml             # Template k3d (1 server, 1 agent, registry local, volumes dags + git)
│   ├── warehouse/                   # Namespace data (PSS restricted), postgres.yaml (3 DBs), whodb.yaml
│   ├── airflow/                     # values.yaml + values-git-bundle.yaml
│   ├── fundamentals/namespace.yaml  # Namespace cnpj-intel (PSS, Quota, LimitRange, ConfigMap, Pod normal, Pod OOMKilled, Job)
│   ├── keda/                        # values.yaml + workloads.yaml (worker + TriggerAuthentication + ScaledObject)
│   ├── observability/               # prometheus.yaml (scrape + alertas + ConfigMaps Grafana), kube-state-metrics.yaml,
│   │                                # dashboards.yaml (cnpj-demo, airflow-health, kubernetes-health) + grafana-values.yaml
│   └── argo/                        # demo/namespace.yaml, executor-rbac.yaml, workflow-smoke.yaml, workflows-install/
└── tests/                           # 100 testes unitários/contrato (sources, ingest, dags AST+DagBag, cli, lab, helm_render)
```

### Principais comandos para usar em aula
```bash
uv run cnpj-lab preflight                       # Diagnóstico Linux/WSL2, binários, Docker, RAM, inotify, portas
uv run cnpj-lab up --modules core               # Sobe k3d + warehouse (Postgres + WhoDB) + Airflow 3.4
uv run cnpj-lab up --modules all                # Sobe toda a stack (+ fundamentals, keda, observability, argo)
uv run cnpj-lab up --modules airflow --git-bundle --skip-build  # Ativa GitDagBundle versionado
uv run cnpj-lab sync-dags                       # Atualiza .local/git-origin/repo.git com o HEAD
uv run cnpj-lab backfill --from-date 2026-09-01 --to-date 2026-10-01 --dry-run
uv run cnpj-lab backfill --from-date 2026-09-01 --to-date 2026-10-01  # Backfill nativo Airflow 3
uv run cnpj-lab smoke --target all              # Valida warehouse, airflow, pipeline, backfill, keda, observability, argo
uv run cnpj-lab status                          # Nodes, pods, kubectl top, URLs e caminhos de secrets
uv run cnpj-lab down                            # Remove cluster k3d, registry e .local/k3d + .local/secrets
```

---

## 5. Mapeamento das Aulas (referência direta para o roteiro)

- **Aula 1 — Do script monolítico à orquestração em containers:**
  - Problema real com dados públicos da Receita (`cnpj_intel`: ZIPs em `latin-1`/`;`, duplicatas com conflito, streaming sem estourar memória).
  - Setup portável Linux e Windows/WSL2 (`cnpj-lab preflight` + `.wslconfig` + `k3d`), build multi-stage do `Dockerfile` (`uv` + `dbt-fusion` + Airflow slim) e push para o registry local `127.0.0.1:5111`.
- **Aula 2 — Fundamentos de Kubernetes para Engenharia de Dados:**
  - Cluster `k3d-cnpj-intel` (1 control-plane + 1 worker agent) com `kubeconfig` isolado (`.local/k3d/kubeconfig`).
  - Manifestos declarativos em `infra/fundamentals/namespace.yaml` (namespace `cnpj-intel`) e `infra/warehouse/` (namespace `data`):
    - **Namespace, Labels padrão** (`part-of`, `owner`), **Pod Security Standards (`restricted`)**, **`ResourceQuota`** e **`LimitRange`**.
    - **Pod saudável vs `OOMKilled`** (`fundamentals-normal` vs `fundamentals-oom` — excelente demonstração ao vivo com `kubectl describe pod` e `kubectl top pods -A` usando o `metrics-server` nativo do k3d!).
    - **Job batch (`fundamentals-job`)**, **ConfigMap** e **Secret** aplicado declarativamente sem expor valores em argumentos.
    - **Stateful storage + Service:** `PVC` (`local-path` 2Gi) + Deployment `Recreate` do **PostgreSQL 17** (`postgres.data.svc.cluster.local:5432`) com script init idempotente criando os 3 bancos (`airflow`, `warehouse`, `keda_queue`) + **WhoDB** (`LoadBalancer:8081` → `http://127.0.0.1:18081`) para inspecionar bancos/schemas via navegador.
- **Aula 3 — Airflow 3 no Kubernetes com `KubernetesExecutor` e DAG Bundles:**
  - Helm Chart `1.22.0` + `values.yaml` (banco externo no Postgres unificado, `SimpleAuthManager`, `pod_template_file.yaml` usando nossa imagem customizada, perfis `LIGHT`/`MEDIUM`/`HEAVY` em `src/cnpj_intel/k8s.py`).
  - **DAG Bundles:** `LocalDagBundle` no dia a dia vs `GitDagBundle` (`values-git-bundle.yaml` + `cnpj-lab sync-dags` + `git_bundle_smoke`) mostrando versionamento de DAGs na UI do Airflow 3 e a diferença entre versionar a DAG no bundle vs código/dbt imutáveis na imagem.
- **Aula 4 — Pipeline CNPJ em Escala (DTM, Isolamento, dbt Fusion + Cosmos Watcher, Resiliência & Backfill):**
  - `cnpj_pipeline`: Dynamic Task Mapping paralelo (`load_raw_archive.expand`, `max_active_tis_per_dag=2`), retries + backoff exponencial + `on_failure_callback` sem PII.
  - Isolamento de dependências: `cnpj_isolated_audit` com `@task.kubernetes` rodando `python:3.13-slim` fora da imagem do Airflow.
  - **dbt Fusion + Astronomer Cosmos (`ExecutionMode.WATCHER`):** 1 pod produtor `MEDIUM` rodando `dbt build` + sensores deferrable `LIGHT` por modelo + testes singulares de reconciliação (`assert_mart_reconciles_with_staging`).
  - **Backfill nativo do Airflow 3:** `schedule="@monthly"`, `catchup=False`, `max_active_runs=1`, executando `2026-09` e `2026-10` via CLI/UI (`cnpj-lab backfill`) e validando multi-mês ao vivo no **WhoDB**:
    ```sql
    SELECT compet_month, COUNT(*) AS grupos, SUM(estabelecimentos) AS estabs
    FROM marts.fct_mercado_cnpj
    GROUP BY 1 ORDER BY 1;
    ```
- **Aula 5 — Governança orientada a Assets, CI/CD e GitOps:**
  - Data-aware scheduling com Airflow 3 **`Asset`** (`cnpj_pipeline` → `CNPJ_MART_ASSET` → `cnpj_mart_metrics`).
  - CI completo em `.github/workflows/ci.yml` (`ruff`, `ty`, `pytest`, `dbt parse`, `helm template` + `kubeconform`, `docker build`).
  - **Argo CD** (GitOps) + **Argo Workflows** (`workflow-smoke.yaml` + RBAC `cnpj-workflow-executor`).
- **Aula 6 — Escalabilidade orientada a eventos (KEDA) e Observabilidade:**
  - **KEDA** com `ScaledObject` + `TriggerAuthentication` lendo `keda_queue.validation_jobs` no Postgres unificado (`0 → 2 → 0` workers concorrentes com `FOR UPDATE SKIP LOCKED`).
  - **Observabilidade:** `cnpj_mart_metrics` → `airflow-statsd:9125` → **Prometheus** (scrape de `airflow-statsd`, `kube-state-metrics` e kubelet `/metrics/resource`, regras de alerta com `runbook_url`/`dashboard_url`) → **Grafana** com `/d/cnpj-demo`, `/d/airflow-health` e `/d/kubernetes-health`.

---

## 6. Evidências Medidas ao Vivo (`k3d-cnpj-intel`)

Tudo abaixo foi medido com o cluster `k3d-cnpj-intel` no ar em `K3s v1.37.3+k3s1` (1 server + 1 agent) e os **6 módulos** habilitados (`warehouse`, `airflow`, `fundamentals`, `keda`, `observability`, `argo`).

### 6.1 Preflight, `make check` e smoke

| Comando | Resultado medido |
|---|---|
| `uv run cnpj-lab preflight` | `17 ok, 0 warn, 0 fail` |
| `make check` | exit `0` — `ruff check` + `ruff format --check` em **52 arquivos**, `ty check` sem erros, `pytest -q` com **100 passed**, `uv lock --check` válido (**181 pacotes**) |
| `uv run cnpj-lab smoke --target all` | exit `0` — **7/7 targets `[PASS]`** |

Os 7 targets do smoke: `warehouse`, `airflow`, `pipeline`, `backfill`, `keda` (escala `0 -> 2 -> 0`), `observability` e `argo` (Argo CD `v3.6.4` sincronizado + Workflow `Succeeded`).

### 6.2 Consumo dos nodes (`kubectl top nodes`)

| Node | CPU | RAM |
|---|---|---|
| `k3d-cnpj-intel-server-0` | `437m` (`3%`) | `3046Mi` (`9%`) |
| `k3d-cnpj-intel-agent-0` | `119m` (`0%`) | `1377Mi` (`4%`) |
| **Total** | — | **`4423Mi` (~4,3 GiB)** em 2 nodes |

Leituras ociosas posteriores ficam na mesma faixa (≈4,0–4,4 GiB somando server + agent), ou seja: a stack inteira, com Airflow 3, Postgres, KEDA, Prometheus/Grafana e Argo, cabe confortavelmente num laptop de 16 GiB.

### 6.3 Destaques de `kubectl top pods -A`

| Pod | RAM |
|---|---|
| `postgres` | `72Mi` |
| `whodb` | `102Mi` |
| `airflow-scheduler` | `566Mi` |
| `airflow-api-server` | `321Mi` |
| `airflow-triggerer` | `301Mi` |
| `airflow-dag-processor` | `259Mi` |
| `airflow-statsd` | `32Mi` |
| `grafana` | `76Mi` |
| `prometheus` | `45Mi` |
| `keda-operator` | `42Mi` |

### 6.4 Reconciliação multi-mês no PostgreSQL

Backfill nativo do Airflow 3 executado mês a mês; consulta ao vivo no mart (`marts.fct_mercado_cnpj`):

| `compet_month` | Linhas no mart | Estabelecimentos distintos na origem |
|---|---|---|
| `2026-09` | `1923` | `2000` |
| `2026-10` | `1929` | `2000` |
| `2026-11` | `1911` | `2000` |
| `2026-12` | `1901` | `2000` |
| **Total** | **`8000`** estabelecimentos | `2000` por partição, **sem fan-out** |

```sql
SELECT compet_month, COUNT(*) AS linhas, SUM(estabelecimentos) AS estabelecimentos
FROM marts.fct_mercado_cnpj
GROUP BY 1 ORDER BY 1;
```

Cada partição tem exatamente `2000` estabelecimentos, o que prova que o `DELETE`/`INSERT` idempotente por `(compet_month, source_file)` e o `max_active_runs=1` evitam duplicação entre execuções — o teste singular `assert_mart_reconciles_with_staging` cobre a mesma invariante em CI.

### 6.5 Screenshots de evidência (`EVIDENCE/screenshots/`, 2880x1800)

| Arquivo | O que prova |
|---|---|
| `airflow-dags.png` | As 5 DAGs Airflow 3 carregadas pelo DAG Bundle, sem erros de import |
| `airflow-cnpj-graph.png` | Grafo do `cnpj_pipeline`: DTM (`load_raw_archive.expand`) → Cosmos WATCHER → `publish_mart_asset` |
| `airflow-backfills.png` | Backfills nativos multi-mês (`2026-09` a `2026-12`) concluídos |
| `airflow-assets.png` | Asset `fct_mercado_cnpj` publicado e consumido pelo `cnpj_mart_metrics` |
| `whodb-mart-select.png` | Query ao vivo no mart via WhoDB, mostrando a reconciliação das 4 partições |
| `grafana-dashboard.png` | Dashboard `cnpj-demo` no Grafana com Estabelecimentos, Empresas distintas e Conflitos |
