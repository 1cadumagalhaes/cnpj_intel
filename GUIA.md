# Guia Prático do Curso — CNPJ Intel

> **Curso:** Engenharia de Dados: Orquestração em Escala com Kubernetes  
> **Escopo:** Guia passo a passo unificado para **Linux** e **Windows (WSL2 + Docker Desktop)** cobrindo todas as 6 aulas.  
> **Regra de isolamento:** Todos os comandos de cluster usam o kubeconfig isolado em `.local/k3d/kubeconfig` (contexto `k3d-cnpj-intel`) — o seu `~/.kube/config` global nunca é alterado.

---

## Mapa Rápido de Acesso Local

Quando o laboratório estiver no ar (`uv run cnpj-lab up --modules all` ou módulos específicos), o `ServiceLB` do `k3d` expõe os serviços diretamente em `127.0.0.1` (sem `kubectl port-forward` manual):

| Serviço | URL / Endpoint | Credenciais / Observações |
|---|---|---|
| **Airflow 3 UI / API** | `http://127.0.0.1:18080` | Usuário `admin`; senha em `.local/secrets/airflow-admin-password` |
| **WhoDB (SQL UI)** | `http://127.0.0.1:18081` | Perfis pré-carregados: `warehouse`, `airflow`, `keda_queue` |
| **Grafana** | `http://127.0.0.1:13000/d/cnpj-demo` | Usuário `admin`; senha em `.local/secrets/grafana-admin-password`. Também `/d/airflow-health`, `/d/kubernetes-health` e `/d/postgres-health` |
| **Prometheus** | `http://127.0.0.1:19090` | Métricas StatsD, `kube-state-metrics`, `postgres-exporter` e kubelet; regras de alerta de CNPJ, Airflow, Kubernetes e PostgreSQL |
| **Argo CD UI** | `http://127.0.0.1:18443` | Usuário `admin`; senha inicial no Secret `argocd/argocd-initial-admin-secret` (impressa por `cnpj-lab status --show-passwords`) |
| **Argo Workflows UI** | `http://127.0.0.1:12746` | Sem login (`--auth-mode=server --secure=false`, acesso HTTP local) |
| **Registry OCI local** | `127.0.0.1:5111` | Espelho interno dentro do `k3s`: `k3d-cnpj-registry.localhost:5000` |
| **PostgreSQL interno** | `postgres.data.svc.cluster.local:5432` | Bancos isolados: `airflow`, `warehouse`, `keda_queue` |

Você pode listar URLs, pods, consumo e caminhos das senhas a qualquer momento com:

```bash
uv run cnpj-lab status
# Para imprimir também os valores das senhas locais e a senha inicial do admin do Argo CD:
uv run cnpj-lab status --show-passwords
```

### Acesso pela tailnet (outra máquina / navegador do Windows)

Para abrir Airflow, WhoDB, Grafana, Prometheus, a UI do Argo CD (`18443`) e a UI do Argo Workflows (`12746`) de outro dispositivo do seu tailnet (inclusive o navegador do Windows quando o lab roda no WSL2), publique as portas com `tailscale serve` — HTTPS por porta, sem expor nada na internet:

```bash
# Cria/atualiza as exposições (idempotente) e imprime as URLs (padrão: core,observability,argo)
uv run cnpj-lab tailnet

# Só Airflow e WhoDB
uv run cnpj-lab tailnet --modules core

# Remover as exposições
uv run cnpj-lab tailnet --off
```

O comando exige `tailscale up` no host, MagicDNS e *HTTPS certificates* habilitados no admin do Tailscale (necessário para o certificado do `ts.net`). As URLs saem no formato `https://<host>.<tailnet>.ts.net:<porta>` — as mesmas portas do `127.0.0.1` acima.

---

---

## Setup Paralelo: Linux e Windows (WSL2 + Docker Desktop)

Toda a automação local do projeto passa pela CLI Python **`cnpj-lab`** (via `uv`), garantindo comportamento idêntico entre Linux e Windows/WSL2.

### Pré-requisitos

| Ferramenta | Versão / Observação | Obrigatória |
|---|---|---|
| **`uv`** | Gerenciador Python (`requires-python >=3.13,<3.14`) | Sim |
| **Docker** | Docker Engine (Linux) ou Docker Desktop com backend **WSL2** (Windows) | Sim |
| **`k3d`** | **`v5.9.0`** | Sim |
| **`kubectl`** | Cliente Kubernetes compatível com `v1.37` | Sim |
| **`helm`** | Helm v3/v4 | Sim |
| **`git`** | Git CLI | Sim |
| **`kubeconform`** | Validação estrita de manifestos Kubernetes (`v0.6.7` no CI) | Opcional |
| **`dbt` (dbt Fusion)** | **`2.0.18`** (GA) em `~/.local/bin/dbt` (usado localmente em `dbt parse`; exige `DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true`) | Opcional |

### Passo 1 — Configurar o sistema operacional e instalar binários

#### Opção A: Linux nativo

1. Instale `uv`, Docker Engine (com seu usuário no grupo `docker`), `kubectl` e `helm`.
2. Instale o **`k3d` v5.9.0** pelo script oficial:
   ```bash
   curl -s https://raw.githubusercontent.com/k3d-io/k3d/main/install.sh | TAG=v5.9.0 bash
   ```
3. (Opcional) Instale o **dbt Fusion `2.0.18`** (GA) em `~/.local/bin/dbt`:
   ```bash
   curl -fsSL https://public.cdn.getdbt.com/fs/install/install.sh | bash -s -- --update --version 2.0.18
   export PATH="$HOME/.local/bin:$PATH"
   export DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true
   dbt --version   # imprime "dbt 2.0.18"
   ```
4. Ajuste os limites de `inotify` caso o `preflight` aponte `max_user_instances <= 128` (comum ao rodar múltiplos pods no `k3s`):
   ```bash
   sudo sysctl -w fs.inotify.max_user_instances=512 fs.inotify.max_user_watches=524288
   ```
5. Clone o repositório e entre na pasta:
   ```bash
   git clone https://github.com/1cadumagalhaes/cnpj_intel.git
   cd cnpj_intel
   ```

#### Opção B: Windows (WSL2 + Docker Desktop)

> **Atalho:** os passos abaixo estão empacotados em scripts idempotentes em [`tools/wsl/`](tools/wsl/README.md). Depois de instalar o Windows/WSL2 e o Docker Desktop, rode dentro do terminal Ubuntu: `bash tools/wsl/install-all.sh` (use `--check-only` antes, para auditar sem alterar nada).

1. **Docker Desktop:** Ative o backend **WSL 2 based engine** e habilite a integração com a sua distribuição Ubuntu/Linux em *Settings → Resources → WSL Integration*.
2. **Alocação de memória no `%UserProfile%\.wslconfig`:** Crie ou edite o arquivo no Windows (`C:\Users\<seu-usuario>\.wslconfig`) para garantir pelo menos 6 GiB disponíveis para o daemon Docker (o recomendado para rodar toda a stack é 8 GB):
   ```ini
   [wsl2]
   memory=8GB
   processors=4
   ```
   Depois de editar, reinicie o WSL no PowerShell com `wsl --shutdown` e abra o terminal WSL2 novamente.
3. **Clone no filesystem `ext4` nativo do WSL2 (OBRIGATÓRIO):**
   - Clone sempre dentro do Linux no WSL2, por exemplo em `~/work/cnpj_intel`.
   - **NUNCA** clone em `/mnt/c/...`: o driver DrvFs/9p do Windows quebra permissões `chmod 600` (exigidas por `.local/k3d/kubeconfig` e `.local/secrets/*`) e degrada drasticamente o I/O do Docker e do PostgreSQL.
   - O arquivo `.gitattributes` do repositório já garante `eol=lf` para Python, YAML, SQL, Markdown e `Dockerfile`.
4. **Binários Linux dentro do WSL2 (evite `.exe` do Windows no `$PATH`):**
   - Se você instalou ferramentas no Windows (ex.: `winget install k3d-io.k3d` ou `scoop install k3d`), garanta que dentro do terminal WSL2 os comandos `docker`, `kubectl`, `helm` e `k3d` resolvam para **binários Linux** em `/usr/local/bin` ou `~/.local/bin` antes do `$PATH` herdado do Windows.
   - O comando `cnpj-lab preflight` bloqueia explicitamente qualquer executável terminado em `.exe` via interop do WSL.
   - Dentro do WSL2, instale os binários Linux (`uv`, `kubectl`, `helm`, `k3d v5.9.0` e opcionalmente `dbt Fusion 2.0.18`):
     ```bash
     curl -LsSf https://astral.sh/uv/install.sh | sh
     curl -s https://raw.githubusercontent.com/k3d-io/k3d/main/install.sh | TAG=v5.9.0 bash
     curl -fsSL https://public.cdn.getdbt.com/fs/install/install.sh | bash -s -- --update --version 2.0.18
     ```
5. **Ajuste de `inotify` no WSL2** (se necessário):
   ```bash
   sudo sysctl -w fs.inotify.max_user_instances=512 fs.inotify.max_user_watches=524288
   ```

### Passo 2 — Sincronizar dependências e validar o ambiente

Da raiz do repositório (tanto no Linux quanto dentro do terminal WSL2):

```bash
uv sync --locked --all-groups
uv run cnpj-lab preflight
```

O `preflight` valida filesystem nativo (sem `/mnt/`), binários (`docker`, `k3d`, `kubectl`, `helm`, `git`, mais opcionais `kubeconform` e `dbt`), alcance e memória do daemon Docker, arquitetura (`amd64`/`arm64`), `inotify` e disponibilidade das portas locais (`18080`, `18081`, `13000`, `19090`, `5111`).

Resultado real verificado:

```text
Summary: 17 ok, 0 warn, 0 fail
```

Se desejar saída estruturada para scripts ou diagnóstico rápido, use `uv run cnpj-lab preflight --json`.

---

## Aula 1 — Do script monolítico à orquestração em containers

Nesta aula você sai da execução Python local de ingestão para uma imagem OCI reprodutível publicada em registry local e executada no cluster `k3d`.

### 1.1 Ingestão local streaming com `cnpj-intel`

O pacote `src/cnpj_intel/` implementa duas origens: `demo` (100% offline/determinística) e `receita` (download streaming WebDAV da Receita Federal via `httpx`).

1. **Gerar os 9 ZIPs determinísticos de demonstração** (formato oficial `latin-1` separado por `;`, com **2.000 estabelecimentos** e **1.002 registros de empresas**):
   ```bash
   uv run cnpj-intel seed-demo --month 2026-11
   ```
   Os arquivos são gravados em `.local/cnpj-data/demo/raw/2026-11`: `Cnaes.zip`, `Municipios.zip`, `Naturezas.zip`, `Empresas0.zip`, `Empresas1.zip`, `Estabelecimentos0.zip` a `Estabelecimentos3.zip`.

2. **Descobrir os arquivos disponíveis para a competência:**
   ```bash
   uv run cnpj-intel discover --month 2026-11 --mode demo
   ```

3. **Entender a ingestão segura (`src/cnpj_intel/ingest.py`):**
   - Valida que cada ZIP possui exatamente um membro seguro (sem path traversal) e verifica tamanho e **CRC-32** em streaming (`_CrcVerifiedStream`), sem extrair arquivos gigantes em disco.
   - Faz **projeção estrita sem PII** (`RAW_TABLE_COLUMNS` em `src/cnpj_intel/db.py`), descartando razão social, nome fantasia, endereço, telefone, fax e e-mail antes mesmo de gravar no banco.
   - Em caso de linha malformada, `CsvParseError` omite o conteúdo da linha para não vazar dados nos logs.
   - Carrega via `COPY ... FROM STDIN` em `TEMP TABLE ... ON COMMIT DROP` dentro de transação atômica com `DELETE`/`INSERT` idempotente por `(compet_month, source_file)`.

   Se quiser testar a CLI `load` diretamente contra um PostgreSQL acessível (por exemplo com `WAREHOUSE_DATABASE_URL` ou `--dsn`), use:
   ```bash
   uv run cnpj-intel load --month 2026-11 --mode demo --offline
   uv run cnpj-intel status --month 2026-11
   ```

### 1.2 Empacotamento multi-stage (`Dockerfile`) e Registry OCI local

O `Dockerfile` combina três estágios para gerar uma imagem enxuta e determinística:
- **Estágio `uv-bin`:** copia o binário `uv` de `ghcr.io/astral-sh/uv:0.13.0`.
- **Estágio `dbt-fusion-builder`:** instala o **`dbt Fusion 2.0.18`** sobre `python:3.13-slim`.
- **Imagem final:** parte de `apache/airflow:slim-3.4.0-python3.13`, instala as dependências travadas via `uv export --frozen --no-dev` + `apache-airflow[statsd]==3.4.0`, instala o pacote local `cnpj_intel`, copia o projeto `dbt/` e já pré-compila o `manifest.json` com `DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true dbt parse --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt`.

Para subir o cluster `k3d`, criar o registry OCI local (`127.0.0.1:5111` no host / `k3d-cnpj-registry.localhost:5000` dentro do k3s), buildar/enviar a imagem e implantar o núcleo (`warehouse` + `airflow`), execute:

```bash
uv run cnpj-lab up --modules core
```

> **Dica:** Sempre que alterar código Python em `src/` ou modelos em `dbt/` e quiser apenas reconstruir e publicar a imagem sem recriar tudo do zero, rode `uv run cnpj-lab build-image`.

---

## Aula 2 — Fundamentos de Kubernetes para Engenharia de Dados

Nesta aula você explora a anatomia do cluster, governança de namespaces, comportamento de memória (`OOMKilled`), cargas batch e banco stateful unificado.

### 2.1 Cluster `k3d-cnpj-intel` e kubeconfig isolado

O template `infra/k3d/cluster.yaml` cria o cluster `k3d-cnpj-intel` com:
- **Imagem:** `rancher/k3s:v1.37.3-k3s1` (`1 server` + `1 agent`, `--disable=traefik`).
- **Portas mapeadas no `loadbalancer`:** `18080`, `18081`, `13000`, `19090` (plus registry em `5111`).
- **Volumes nos nós:** `./dags` montado em `/var/lib/cnpj-dags` e `.local/git-origin` montado em `/var/lib/cnpj-git`.
- **Kubeconfig isolado:** salvo com permissão `0600` em `.local/k3d/kubeconfig`.

Para facilitar os comandos `kubectl` nesta aula, você pode passar `--kubeconfig .local/k3d/kubeconfig` ou exportar na sessão atual do terminal:

```bash
export KUBECONFIG="$PWD/.local/k3d/kubeconfig"
kubectl get nodes -o wide
```

### 2.2 Segurança, cotas e workloads em `cnpj-intel`

Suba os módulos principais junto com os manifestos didáticos da Aula 2 (`infra/fundamentals/namespace.yaml`):

```bash
uv run cnpj-lab up --modules core,fundamentals
```

O manifesto `infra/fundamentals/namespace.yaml` cria no namespace `cnpj-intel`:
- **`PodSecurity` `restricted`:** `pod-security.kubernetes.io/enforce: restricted` (todos os pods rodam sem root, sem escalonamento de privilégio, com `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]` e `seccompProfile: RuntimeDefault`).
- **`ResourceQuota` (`cnpj-intel-budget`):** limita o namespace a `requests.cpu: "2"`, `requests.memory: 2Gi`, `limits.cpu: "4"`, `limits.memory: 4Gi`, `pods: "20"`, `persistentvolumeclaims: "2"`, `services: "8"`, `count/jobs.batch: "8"`, `count/cronjobs.batch: "4"`.
- **`LimitRange` (`cnpj-intel-defaults`):** define padrões por container (`defaultRequest: 25m/32Mi`, `default: 250m/128Mi`, `min: 10m/16Mi`, `max: 1/512Mi`).
- **`ConfigMap` (`cnpj-intel-runtime`) e `Secret` (`fundamentals-secret`):** o Secret é gerado localmente em `.local/secrets/fundamentals-token` e aplicado via `stdin` declarativo, sem expor o valor em argumentos de CLI.
- **Pods e Jobs para comparação ao vivo:**
  - `fundamentals-normal` (`Running`): `busybox:1.37.0` com `requests: 10m/16Mi` e `limits: 50m/32Mi`.
  - `fundamentals-oom` (`OOMKilled`): `python:3.13-alpine` tentando alocar `96 MiB` (`bytearray(96*1024*1024)`) com `limits.memory: 48Mi`.
  - `fundamentals-job` (`Completed`): `Job` com `backoffLimit: 0`, `activeDeadlineSeconds: 60` e `ttlSecondsAfterFinished: 300` (além de `fundamentals-cronjob` agendado a cada 15 minutos).

Inspecione tudo com `kubectl`:

```bash
kubectl -n cnpj-intel get pods,jobs,cronjobs,configmaps,secrets,resourcequota,limitrange
kubectl -n cnpj-intel describe pod fundamentals-oom
kubectl -n cnpj-intel logs job/fundamentals-job
kubectl top nodes
kubectl top pods -A
```

### 2.3 PostgreSQL Unificado e WhoDB (`data` namespace)

Em vez de subir um banco separado para cada ferramenta, os manifestos `infra/warehouse/namespace.yaml`, `infra/warehouse/postgres.yaml` e `infra/warehouse/whodb.yaml` mantêm um **PostgreSQL `17.6-alpine` único** (`postgres.data.svc.cluster.local:5432`) protegido por `PodSecurity restricted`, `PVC local-path 2Gi` (`postgres-data`) e estratégia `Recreate`.

O `ConfigMap` `postgres-init` cria de forma idempotente **3 roles e bancos isolados**:
1. **`airflow`:** metastore do Apache Airflow.
2. **`warehouse`:** camadas `raw`, `staging`, `intermediate`, `marts` e `dbt_test__audit`.
3. **`keda_queue`:** tabela `validation_jobs` consumida na Aula 6 pelo KEDA.

Para explorar tabelas e rodar SQL pelo navegador sem instalar cliente local:
- Acesse o **WhoDB `0.142.0`** em `http://127.0.0.1:18081`.
- Os perfis **`warehouse`**, **`airflow`** e **`keda_queue`** já aparecem pré-carregados via Secret `whodb-profiles` (`WHODB_POSTGRES`).

Para validar o módulo `warehouse` via CLI:

```bash
uv run cnpj-lab smoke --target warehouse
```

---

## Aula 3 — Airflow 3 no Kubernetes e DAG Bundles

Nesta aula você analisa o deploy do Apache Airflow `3.4.0` (`slim`) com Helm Chart `1.22.0` e experimenta a transição de `LocalDagBundle` para `GitDagBundle`.

### 3.1 Arquitetura do Helm Chart `1.22.0` (`infra/airflow/values.yaml`)

Principais configurações aplicadas por `cnpj-lab`:
- **Executor:** `KubernetesExecutor` (`allowPodLaunching: true`, `allowJobLaunching: false`), criando um pod efêmero por task a partir do `pod_template_file.yaml` usando nossa imagem customizada (`k3d-cnpj-registry.localhost:5111/cnpj-intel-airflow`).
- **Metastore externo:** `postgresql.enabled: false` e `data.metadataSecretName: airflow-metadata` conectando ao PostgreSQL unificado do namespace `data`.
- **Autenticação (`SimpleAuthManager`):** o Secret `airflow-admin-auth` é montado em `/opt/airflow/secrets-ro` e copiado na inicialização do `api-server` para um `emptyDir` gravável em `/opt/airflow/secrets/simple-auth-passwords.json` (`chmod 600`), respeitando `readOnlyRootFilesystem` / `PodSecurity`.
- **Perfis de recursos (`src/cnpj_intel/k8s.py`):**
  - `LIGHT`: `requests 100m/256Mi`, `limits 500m/512Mi`
  - `MEDIUM`: `requests 250m/512Mi`, `limits 1/1Gi`
  - `HEAVY`: `requests 500m/1Gi`, `limits 2/2Gi`

Para testar a saúde da API, zero erros de importação e um pod real do `KubernetesExecutor` via `synthetic_smoke`:

```bash
uv run cnpj-lab smoke --target airflow
```

Acesse a UI em `http://127.0.0.1:18080` com usuário `admin` e a senha de `.local/secrets/airflow-admin-password`.

### 3.2 DAG Bundles: `LocalDagBundle` vs `GitDagBundle`

No Airflow 3, o `dag-processor` substitui sidecars legados de `git-sync` por **DAG Bundles** configurados em `dagProcessor.dagBundleConfigList`, armazenados em `dag_bundle_storage_path: /opt/airflow/dag_bundles` (montado em `emptyDir` limitado a `1Gi` em `values.yaml`):

1. **Modo padrão (`LocalDagBundle`):** definido em `infra/airflow/values.yaml` (`airflow.dag_processing.bundles.local.LocalDagBundle`), lendo `/opt/airflow/dags` diretamente do `hostPath` `/var/lib/cnpj-dags`. Ideal para iterar rápido nas DAGs durante o desenvolvimento.
2. **Modo versionado (`GitDagBundle`):** definido no overlay `infra/airflow/values-git-bundle.yaml` (`airflow.providers.git.bundles.git.GitDagBundle`), apontando para o repositório bare local `file:///var/lib/cnpj-git/repo.git` na branch `main` (`subdir: dags`, `refresh_interval: 30` e `view_url_template` com link direto para o commit no GitHub).

Ative o `GitDagBundle` sem precisar reconstruir a imagem Docker:

```bash
uv run cnpj-lab up --modules airflow --git-bundle --skip-build
```

Sempre que fizer um commit local em `main` e quiser publicar a nova versão das DAGs para o `GitDagBundle`:

```bash
uv run cnpj-lab sync-dags
```

Em seguida, dispare a DAG `git_bundle_smoke` pela UI do Airflow (`http://127.0.0.1:18080`) ou via `kubectl exec` no scheduler para comprovar que o código da DAG vem do bundle Git versionado enquanto o pacote `cnpj_intel` é importado da imagem OCI instalada no container.

> **Regra de ouro (separe topologia de runtime):** **DAG Bundles versionam exclusivamente `dags/`** (a topologia e os parâmetros do fluxo). Já a biblioteca Python **`cnpj_intel`** e o projeto **`dbt/`** permanecem **imutáveis dentro da imagem OCI** (`cnpj-intel-airflow`), garantindo reprodutibilidade entre parser, scheduler e workers.

---

## Aula 4 — Pipeline CNPJ em Escala, dbt Fusion + Cosmos Watcher e Backfill Nativo

Todas as **5 DAGs** do repositório (`dags/*.py`) usam 100% decorators do **Task SDK do Airflow 3** (`@dag`, `@task`, `@task.kubernetes`, `Asset`, `Param`):

| DAG (`dag_id`) | Arquivo | Papel no curso |
|---|---|---|
| `synthetic_smoke` | `dags/synthetic_smoke.py` | Validação determinística do `KubernetesExecutor` |
| `git_bundle_smoke` | `dags/git_bundle_smoke.py` | Prova do `GitDagBundle` + import de `cnpj_intel` da imagem |
| `cnpj_pipeline` | `dags/cnpj_pipeline.py` | Ingestão paralela + dbt Fusion (Cosmos Watcher) + `Asset` + Backfill |
| `cnpj_mart_metrics` | `dags/cnpj_mart_metrics.py` | Agendada por `Asset`; emite gauges UDP para StatsD |
| `cnpj_isolated_audit` | `dags/cnpj_isolated_audit.py` | `@task.kubernetes` em container `python:3.13-slim` isolado |

### 4.1 Dynamic Task Mapping, resiliência e isolamento

Na DAG `cnpj_pipeline`:
1. `resolve_sources` (`LIGHT`) descobre os 9 arquivos da competência alvo.
2. `load_raw_archive.expand(source=sources)` usa **Dynamic Task Mapping** para ingerir os ZIPs em paralelo em pods `MEDIUM`, limitando a concorrência com `max_active_tis_per_dag=2` (ajustável via `CNPJ_MAX_ACTIVE_INGEST`) para proteger o PostgreSQL e o cluster local.
3. Todas as tasks herdam `retries=2`, `retry_delay=20s`, `retry_exponential_backoff=True`, `execution_timeout=30m` e `on_failure_callback=log_dag_failure` (registra apenas `dag_id`, `run_id`, `task_id` e `exception_type`, nunca PII ou segredos).
4. Já `cnpj_isolated_audit` demonstra o `@task.kubernetes` rodando diretamente na imagem oficial `python:3.13-slim` fora da imagem do Airflow, provando isolamento completo de dependências por tarefa.

### 4.2 dbt Fusion `2.0.18` + Astronomer Cosmos (`ExecutionMode.WATCHER`)

Em vez de disparar um pod pesado por modelo dbt, `cnpj_pipeline` configura `DbtTaskGroup` com `ExecutionMode.WATCHER` e `InvocationMode.SUBPROCESS`:
- **1 pod produtor `MEDIUM`** executa `dbt build --log-format json` usando o binário Rust `/usr/local/bin/dbt` (`dbt 2.0.18`, com `DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true` para o adapter `postgres`) e o `manifest.json` pré-compilado (`LoadMode.DBT_MANIFEST`).
- **Sensores deferrable `LIGHT`** (roteados via `dbt_executor_config(execution_config)` para o Triggerer) representam individualmente cada um dos **9 modelos** (`5 staging` → `2 intermediate` → `2 marts`) + testes (`TestBehavior.AFTER_ALL`), mantendo observabilidade granular na UI do Airflow sem explodir o uso de RAM.
- Os **42 testes** do projeto incluem testes de schema (`not_null`, `unique`, `accepted_values`) e 3 testes singulares, como `dbt/tests/assert_mart_reconciles_with_staging.sql` (garante que o total de estabelecimentos em `marts.fct_mercado_cnpj` reconcilia 100% com `staging.stg_estabelecimentos` por `compet_month`), com `+store_failures: true` gravando eventuais violações no schema `dbt_test__audit`.

Execute o pipeline completo para a competência `2026-11` (incluindo o disparo automático de `cnpj_mart_metrics` via `Asset` e a execução de `cnpj_isolated_audit`):

```bash
uv run cnpj-lab smoke --target pipeline
```

### 4.3 Backfill Nativo do Airflow 3 e consulta SQL no WhoDB

A DAG `cnpj_pipeline` é configurada para backfill nativo seguro:
- `schedule="@monthly"`
- `catchup=False`
- `max_active_runs=1` (evita corrida de DDL entre meses simultâneos no dbt)
- `rerun_with_latest_version=False` (preserva a versão histórica do bundle quando solicitado)

1. **Simule primeiro com `--dry-run`:**
   ```bash
   uv run cnpj-lab backfill \
     --from-date 2026-09-01 \
     --to-date 2026-10-01 \
     --no-run-on-latest-version \
     --dry-run
   ```

2. **Execute o backfill real** (e valide a reconciliação dos meses `2026-09`, `2026-10` e `2026-11`):
   ```bash
   uv run cnpj-lab backfill \
     --from-date 2026-09-01 \
     --to-date 2026-10-01 \
     --no-run-on-latest-version

   # Ou execute o smoke completo de backfill (reconcilia 2026-09, 2026-10 e 2026-11 = 6.000 estabelecimentos):
   uv run cnpj-lab smoke --target backfill
   ```
   *(Se quiser testar também `2026-12` e totalizar 4 competências no warehouse, rode `uv run cnpj-lab backfill --from-date 2026-12-01 --to-date 2026-12-01`.)*

3. **Confira os resultados ao vivo no WhoDB** (`http://127.0.0.1:18081`, perfil `warehouse`):
   ```sql
   SELECT compet_month, COUNT(*) AS grupos, SUM(estabelecimentos) AS estabs
   FROM marts.fct_mercado_cnpj
   GROUP BY 1 ORDER BY 1;
   ```
   Com as 4 competências (`2026-09` a `2026-12`) processadas, a consulta retorna `2000` estabelecimentos em cada mês, somando **`8000` estabelecimentos** particionados sem sobrescrever competências anteriores.

---

## Aula 5 — Assets, CI/CD e GitOps

### 5.1 Agendamento orientado a dados com Airflow 3 `Asset`

Em `dags/cnpj_pipeline.py`, a task final `publish_mart_asset` valida os números do mês no PostgreSQL e declara `outlets=[CNPJ_MART_ASSET]`, onde:

```python
Asset("postgres://postgres.data.svc.cluster.local:5432/warehouse/marts/fct_mercado_cnpj")
```

Em `dags/cnpj_mart_metrics.py`, a DAG `cnpj_mart_metrics` define `schedule=[CNPJ_MART_ASSET]`. Assim, sempre que o mart é atualizado com sucesso, o Airflow agenda automaticamente o cálculo e envio das métricas sem depender de cron ou acoplamento rígido.

### 5.2 Pipeline de CI em `.github/workflows/ci.yml`

O repositório executa três jobs automáticos a cada `push` ou `pull_request` em `main`:
1. **`python-and-dbt`:**
   - Roda `uv sync --locked --all-groups` e `make check` (`ruff check .`, `ruff format --check .`, `uv run --locked ty check`, `uv run pytest -q` e `uv lock --check`).
   - Instala `dbt Fusion 2.0.18` (`dbt --version` imprime `dbt 2.0.18`) e executa `dbt parse --project-dir dbt --profiles-dir dbt` com `DBT_ALLOW_EXPERIMENTAL_ADAPTERS=true`.
2. **`k8s-manifests`:**
   - Renderiza com `helm template` e valida com `kubeconform -strict`:
     - `apache-airflow/airflow` (`1.22.0`) com `infra/airflow/values.yaml` e com o overlay `infra/airflow/values-git-bundle.yaml`;
     - `kedacore/keda` (`2.17.2`) com `infra/keda/values.yaml`;
     - `grafana/grafana` (`8.11.3`) com `infra/observability/grafana-values.yaml`.
   - Valida com `kubeconform -strict` todos os manifestos raw (`infra/warehouse/*.yaml`, `infra/fundamentals/namespace.yaml`, `infra/keda/workloads.yaml`, `infra/observability/prometheus.yaml`, `infra/observability/kube-state-metrics.yaml`, `infra/observability/postgres-exporter.yaml`, `infra/observability/dashboards.yaml`, `infra/argo/demo/namespace.yaml`, `infra/argo/executor-rbac.yaml`, `infra/argo/argocd-ui.yaml`, `infra/argo/argo-workflows-ui.yaml`) e valida os CRDs do GitOps com `kubeconform -strict -ignore-missing-schemas` (`infra/argo/root-app.yaml`, `infra/argo/apps/*.yaml`).
3. **`docker-build`:** valida o build da imagem OCI a partir do `Dockerfile`.

Para rodar a mesma verificação Python localmente antes de abrir PR:

```bash
make check
```

### 5.3 GitOps com Argo CD `v3.6.4` e Argo Workflows `v4.1.7`

Para implantar o módulo Argo (`argocd` + `argo` com RBAC dedicado `cnpj-workflow-executor` em `infra/argo/executor-rbac.yaml`):

```bash
uv run cnpj-lab up --modules argo
```

O Argo CD é exposto em `http://127.0.0.1:18443` (`infra/argo/argocd-ui.yaml`: ConfigMap `argocd-cmd-params-cm` com `server.insecure: "true"` e Service `argocd-ui` `LoadBalancer` `8443 → 8080`, publicado pelo mapeamento `18443:8443` do `infra/k3d/cluster.yaml`). A senha inicial do usuário `admin` fica no Secret `argocd/argocd-initial-admin-secret` e aparece em `uv run cnpj-lab status --show-passwords`.

A Web UI do Argo Workflows é exposta em `http://127.0.0.1:12746` sem login (`--auth-mode=server --secure=false` e `readinessProbe.httpGet.scheme: HTTP` via patch em `infra/argo/workflows-install/kustomization.yaml`, Service `argo-workflows-ui` `LoadBalancer` `2746 → 2746` em `infra/argo/argo-workflows-ui.yaml` e mapeamento `12746:2746` em `infra/k3d/cluster.yaml`).

> **Nota de upgrade (cluster criado na Aula 5):** o mapeamento da porta `12746:2746` no loadbalancer do `k3d` exige recriar o cluster com `uv run cnpj-lab down && uv run cnpj-lab up --modules all` (ou, temporariamente sem recriar o cluster, rodar `kubectl -n argo port-forward svc/argo-workflows-ui 12746:2746`).

O GitOps é um **App-of-Apps**:

- `infra/argo/root-app.yaml` — Application `cnpj-platform` sincroniza `infra/argo/apps` do branch corrente;
- `infra/argo/apps/project.yaml` — AppProject `cnpj-intel` (repositórios Git/Helm e namespaces permitidos);
- Applications filhas por sync-wave: `0` `cnpj-warehouse` (`infra/warehouse`, exclui `*.patch.yaml`), `1` `cnpj-airflow` (chart `airflow` `1.22.0` + `values.yaml`), `cnpj-monitoring` (`infra/observability`, exclui `grafana-values.yaml`), `cnpj-grafana` (chart `grafana` `8.11.3` + `grafana-values.yaml`), `2` `cnpj-argo-demo` (`infra/argo/demo`).

O `migrateDatabaseJob` do Airflow leva `argocd.argoproj.io/hook: Sync` e `argocd.argoproj.io/hook-delete-policy: BeforeHookCreation`, então cada sync recria o Job de migração.

Valide a saúde da UI do Argo CD, da Web UI do Argo Workflows (`12746`), as 6 Applications do App-of-Apps e execute o workflow `infra/argo/workflow-smoke.yaml` — um DAG de 3 etapas (`verificar-empresas` ∥ `verificar-estabelecimentos` → `consolidar-prova`) com passagem de parâmetros entre pods (`outputs.parameters`) sob `PodSecurity restricted`, imprimindo `argo-workflows-local-proof: ok`:

```bash
uv run cnpj-lab smoke --target argo
```

### 5.4 DAGs de diagnóstico de erros em `dags/erros/`

A pasta `dags/erros/` reúne cinco DAGs didáticas (todas com `schedule=None`, `catchup=False`, `is_paused_upon_creation=True` e a tag `diagnostico`) para reproduzir falhas comuns no Kubernetes e no Airflow:

| DAG | Falha simulada | Como observar |
|---|---|---|
| `diagnostico_oom` | aloca blocos de 8 MiB até estourar `limits.memory=64Mi` | `OOMKilled` no `kubectl describe pod`, exit code 137 e alerta `KubernetesContainerOomKilled` |
| `diagnostico_erro_codigo` | schema drift em `Estabelecimentos0.zip` (`retries=1` e `on_failure_callback`) | task `failed` após retry e log seguro só com IDs/tipo da exceção; `corrigir_dados=True` conclui com sucesso |
| `diagnostico_timeout` | consulta lenta de 45s contra `execution_timeout=15s` | `AirflowTaskTimeout` imediato (`retries=0`); `duracao_segundos=5` conclui dentro do limite |
| `diagnostico_pod_k8s` | imagem `cnpj-intel-imagem-inexistente:v999` inexistente | `ImagePullBackOff`/`ErrImagePull` e falha após `startup_timeout_seconds=45` |
| `diagnostico_import_error` | import de módulo inexistente no parsing, só quando `CNPJ_SIMULAR_IMPORT_ERROR=1` | DAG some da UI e o erro aparece em `import_errors`/`AirflowDagImportErrors` |

As duas DAGs que sobem Pods usam `on_finish_action="keep_pod"` para preservar o pod e permitir o `kubectl describe`; a `diagnostico_import_error` é segura por padrão (o import só é forçado com a variável de ambiente). Para ligar e desligar o erro de import no Dag Processor e validar o parse:

```bash
kubectl -n airflow set env deploy/airflow-dag-processor CNPJ_SIMULAR_IMPORT_ERROR=1
kubectl -n airflow set env deploy/airflow-dag-processor CNPJ_SIMULAR_IMPORT_ERROR-
```

O contrato das cinco DAGs é verificado em `tests/test_dags.py` (AST TaskFlow, `DagBag` recursivo e os parâmetros de cada falha).

---

## Aula 6 — KEDA e Observabilidade

Se ainda não tiver subido os módulos desta aula, implante-os agora (ou use `--modules all` para garantir a stack inteira):

```bash
uv run cnpj-lab up --modules keda,observability
```

### 6.1 Autoscaling orientado a eventos com KEDA `2.17.2`

O arquivo `infra/keda/workloads.yaml` no namespace `cnpj-intel` define:
- **`Deployment` `keda-signal-worker`:** começa com `replicas: 0` e consome jobs da tabela `keda_queue.validation_jobs` usando `FOR UPDATE SKIP LOCKED` para evitar corrida entre réplicas.
- **`TriggerAuthentication` `keda-signal-db-auth`:** lê a senha do Secret `keda-queue-db`.
- **`ScaledObject` `keda-signal-worker`:** consulta `SELECT COUNT(*) FROM validation_jobs WHERE state IN ('queued', 'running')` a cada `5s` (`pollingInterval: 5`, `cooldownPeriod: 10`, `minReplicaCount: 0`, `maxReplicaCount: 2`).

Teste o ciclo completo **`0 → 2 → 0` pods** (o smoke insere 2 jobs, verifica o processamento paralelo por 2 pods distintos e aguarda o scale-in de volta a `0`):

```bash
uv run cnpj-lab smoke --target keda
```

## Observabilidade

A observabilidade fecha o ciclo entre dados no warehouse e métricas/alertas em tempo real:

1. **Coleta (`cnpj_mart_metrics` → StatsD):** Ao finalizar `cnpj_pipeline`, o `Asset` dispara `cnpj_mart_metrics`, que consulta `marts.fct_mercado_cnpj` e `intermediate.int_estabelecimentos_enriquecidos` e envia três gauges via UDP para `airflow-statsd.airflow.svc:9125`:
   - `cnpj_pipeline_mart_estabelecimentos`
   - `cnpj_pipeline_mart_empresas_distintas`
   - `cnpj_pipeline_mart_conflitos`
2. **Armazenamento e Alertas (Prometheus `v2.55.1`):** Definido em `infra/observability/prometheus.yaml` (`http://127.0.0.1:19090`), faz scrape em quatro fontes — `airflow-statsd.airflow.svc:9102` (job `airflow-statsd`), `kube-state-metrics.monitoring.svc:8080` (job `kube-state-metrics`), `postgres-exporter.monitoring.svc:9187` (job `postgres-exporter`) e o kubelet via proxy do API server em `/api/v1/nodes/<node>/proxy/metrics/resource` (job `kubernetes-kubelet-resource`) — e avalia as regras de alerta nos grupos `cnpj-demo` e `cnpj-platform` (todas com `runbook_url` e `dashboard_url`):
   - `CnpjMartEstabelecimentosAtivos` (`cnpj_pipeline_mart_estabelecimentos > 0` por `1m`, severidade `info`)
   - `CnpjDemoVolumeAcimaDoLimiar` (`cnpj_pipeline_mart_estabelecimentos > 300` por `1m`, severidade `warning` — limiar didático do exercício)
   - `AirflowStatsdTargetDown` (`up{job="airflow-statsd"} == 0` por `1m`, severidade `critical`)
   - `AirflowDagImportErrors` (`airflow_dag_processing_import_errors > 0` por `1m`, severidade `critical`) — pega a DAG travada por erro de import antes de você abrir a UI
   - `KubernetesContainerOomKilled` (container com `kube_pod_container_status_terminated_reason{reason="OOMKilled"} == 1` ou `..._last_terminated_reason{reason="OOMKilled"} == 1` por `1m`, severidade `warning`) — o pod que estourou o limite de memória em vez de simplesmente desaparecer
   - `PostgresExporterDown` (`up{job="postgres-exporter"} == 0 or pg_up == 0` por `1m`, severidade `critical`) — o exporter inacessível ou o PostgreSQL do warehouse fora do ar
   - `PostgresConnectionsHigh` (`sum(pg_stat_database_numbackends) / max(pg_settings_max_connections) > 0.8` por `2m`, severidade `warning`) — conexões acima de 80% do `max_connections`
3. **Visualização (Grafana `11.6.0`):** Implantado via Helm chart `8.11.3` (`infra/observability/grafana-values.yaml`) com datasource Prometheus (`uid=prometheus`) e quatro dashboards provisionados por `infra/observability/dashboards.yaml` (login `admin`, senha em `.local/secrets/grafana-admin-password`):
   - **CNPJ Mart** (`/d/cnpj-demo`): Estabelecimentos, Empresas distintas e Conflitos. No conjunto `demo` os três painéis exibem **`2 K`**, **`1 K`** e **`2`**.
   - **Airflow — Saúde & Execução** (`/d/airflow-health`): DAGs carregadas, erros de import, tempo de parse, tasks concluídas, asset updates, heartbeats, latência do scheduler, slots do `KubernetesExecutor`, pools e throughput — a saúde do orquestrador sem abrir a UI do Airflow.
   - **Kubernetes — Saúde do Cluster** (`/d/kubernetes-health`): nodes `Ready`, pods `Running`/`Pending`/`Failed`, containers `OOMKilled`, CPU e RAM por node e por namespace, top 10 pods por memória e restarts — tudo vindo de `kube-state-metrics` e do kubelet.
   - **PostgreSQL — Saúde & Warehouse** (`/d/postgres-health`): `pg_up`, conexões ativas e uso de `max_connections`, cache hit ratio, deadlocks, transações e tuplas por segundo, cache vs disco e spill temporário, tamanho e saúde por banco — do `postgres-exporter` (`v0.17.1`, PSS `restricted`, autenticado pelo Secret `monitoring/postgres-exporter-auth`).

Valide as métricas de saúde no Prometheus (incluindo `pg_up`), o datasource, os **quatro dashboards** (`cnpj-demo`, `airflow-health`, `kubernetes-health`, `postgres-health`) e o disparo de alerta (gravando registro em `.local/alerts/alertas.log`):

```bash
uv run cnpj-lab smoke --target observability
```

Para executar **todos** os smokes da stack de uma vez (`warehouse`, `airflow`, `pipeline`, `backfill`, `keda`, `observability`, `argo`):

```bash
uv run cnpj-lab smoke --target all
```

### 6.2 Consumo de Recursos Medido e Limpeza

Consumo medido em execução completa da stack no cluster `k3d-cnpj-intel`:

| Alvo | CPU | Memória |
|---|---|---|
| Nó `k3d-cnpj-intel-server-0` | `437m` | `3046Mi` |
| Nó `k3d-cnpj-intel-agent-0` | `119m` | `1377Mi` |
| **Total do cluster** | **`556m`** | **`4423Mi`** |
| Pod `postgres` (`data`) | — | `72Mi` |
| Pod `whodb` (`data`) | — | `102Mi` |

Ao concluir o laboratório, remova o cluster `k3d-cnpj-intel`, o registry local e os arquivos temporários em `.local/k3d` e `.local/secrets`:

```bash
uv run cnpj-lab down
```

---

## Run real — base completa da Receita Federal (depois da Aula 6)

Até aqui todo o laboratório rodou em `mode="demo"`: 9 ZIPs sintéticos, **2.000 estabelecimentos** e **1.002 empresas**, que cabem em 512Mi de RAM. Este módulo roda **a competência real inteira** da Receita Federal (`mode="receita"`), que é o que mostra onde a pipeline dói de verdade.

Números medidos nesta máquina (competência `2026-11`, host de 12 cores / 31 GiB):

| Etapa | Medida |
|---|---|
| ZIPs baixados via WebDAV | **23 arquivos**, `6,43 GiB` compactados |
| Linhas brutas no `raw` | **`145.449.026`** (`estabelecimentos` `8.772 MB`, `empresas` `5.633 MB`) |
| Banco `warehouse` depois do build | **`37 GB`** |
| Duração da `cnpj_pipeline` | **`47m46s`** (`37/37` tasks `success`) |
| `int_empresas_consenso` / `int_estabelecimentos_enriquecidos` | `2m36s` / `16m02s` |
| `marts.fct_mercado_cnpj` | `122 MB`, **`753.924`** linhas |
| Totais publicados no Prometheus | **`74.373.417`** estabelecimentos, **`28.654.378`** ativos, **`71.068.585`** empresas distintas, **`51`** conflitos |

### Pré-requisitos de dimensionamento

| Recurso | `demo` (aulas) | `run real` |
|---|---|---|
| Memória do daemon Docker | `8 GB` (`.wslconfig`) | **`≥ 12 GB`** — não roda nos 8 GB do padrão do curso |
| Disco livre no host | `2 GB` (PVC do Postgres) | **`≥ 45 GB`** |
| `postgres` (limits) | `250m` / `512Mi` | `6` CPU / `6Gi` (patch abaixo) |
| `statement_timeout` | `120s` | `1800s` |

### 1. O que muda no código (e por quê)

Os ajustes abaixo foram feitos depois de ver a carga real quebrar:

| Arquivo | Mudança | Sintoma que ela resolve |
|---|---|---|
| `src/cnpj_intel/db.py` | timeouts lidos de `WAREHOUSE_STATEMENT_TIMEOUT_MS` / `WAREHOUSE_IDLE_TX_TIMEOUT_MS` | `COPY` de `Estabelecimentos0.zip` (2,16 GiB) estourava o timeout fixo de 2 min |
| `src/cnpj_intel/ingest.py` | remove bytes `\x00` antes do `csv.reader` | os arquivos reais trazem NUL dentro do `latin-1` e o Postgres rejeita a linha |
| `dbt/models/staging/stg_estabelecimentos.sql` | valida `AAAAMMDD` (ano 1800–2100, mês 1–12, dia válido com bissexto) antes do `to_date` | datas impossíveis da base real abortavam o `dbt build` |
| `dbt/dbt_project.yml` | `intermediate` materializada como `table` (era `view`) | view de 37M linhas recompilava a cada leitura e os marts não terminavam |
| `dags/cnpj_pipeline.py` | `dagrun_timeout` 2h→4h, `execution_timeout` 60 min no ingest, 2h no dbt, `threads` via `DBT_THREADS` | a run real leva ~48 min e o `dbt build` sozinho passa de 30 min |
| `dags_classic/cnpj_pipeline_classic.py` | os mesmos ajustes | é o espelho clássico, tem que acompanhar |
| `dags/cnpj_mart_metrics.py` | `dagrun_timeout` 10→20 min, `execution_timeout` 5→15 min | o `COUNT(DISTINCT cnpj_basico)` sobre 71M empresas passa de 5 min |

### 2. Ajustar o PostgreSQL para a escala real

> **GitOps (Argo CD):** o App-of-Apps sincroniza `infra/warehouse` na Application `cnpj-warehouse` com `selfHeal: true`. O `infra/warehouse/postgres-run-real.patch.yaml` não está no Git (o `directory.exclude` cobre `*.patch.yaml`), então **desligue o auto-sync de `cnpj-warehouse` antes de aplicar o patch** — senão o Argo CD reverte o Deployment `postgres` para o `infra/warehouse/postgres.yaml` do branch `final`:
>
> ```bash
> kubectl -n argocd patch application cnpj-warehouse --type=merge \
>   -p '{"spec":{"syncPolicy":{"automated":null}}}'
> ```
>
> Ou, na UI do Argo CD (`http://127.0.0.1:18443`), abra `cnpj-warehouse` e use **Disable Auto-Sync**. Para voltar ao estado declarativo, incorpore o patch em `infra/warehouse/postgres.yaml` no Git e reative o auto-sync (`syncPolicy.automated: {prune: true, selfHeal: true}`).

```bash
export KUBECONFIG="$PWD/.local/k3d/kubeconfig"
kubectl -n data patch deployment postgres --type=strategic \
  --patch-file infra/warehouse/postgres-run-real.patch.yaml
kubectl -n data rollout status deployment/postgres --timeout=180s
```

O patch (`infra/warehouse/postgres-run-real.patch.yaml`) sobe os limits para `6`/`6Gi`, troca os `args` do Postgres (`shared_buffers=1536MB`, `work_mem=64MB`, `maintenance_work_mem=512MB`, `max_wal_size=4GB`, `synchronous_commit=off`, paralelismo) e dá `2Gi` de `/dev/shm` — sem isso o `dbt build` morre em `could not resize shared memory segment`.

> **Atenção ao PVC:** `postgres-data` continua pedindo `2Gi` (`local-path` não impõe cota). Os `37 GB` ficam no disco do nó — em VM/WSL2 com pouco disco isso derruba o Docker, não o Postgres.

### 3. Variáveis de ambiente do Airflow

```bash
helm upgrade airflow apache-airflow/airflow -n airflow --reuse-values \
  -f infra/airflow/values-run-real.yaml
kubectl -n airflow rollout status deployment/airflow-scheduler --timeout=300s
```

`infra/airflow/values-run-real.yaml` acrescenta `WAREHOUSE_STATEMENT_TIMEOUT_MS=1800000`, `CNPJ_MAX_ACTIVE_INGEST=4` (4 pods de ingestão em paralelo) e `DBT_THREADS=2`.

### 4. Disparar a competência real

```bash
kubectl -n airflow exec deploy/airflow-scheduler -- \
  airflow dags trigger cnpj_pipeline -c '{"mode": "receita", "month": "2026-11"}'
```

Acompanhe com `airflow dags list-runs -d cnpj_pipeline` ou na UI (`http://127.0.0.1:18080`). Quando o Asset `fct_mercado_cnpj` fecha, `cnpj_mart_metrics` dispara sozinho e publica os três gauges no StatsD.

Se o Grafana foi reiniciado depois da run, os gauges somem com o Prometheus (são gauge em memória do exporter): reexecute a métrica com `airflow dags trigger cnpj_mart_metrics`.

### 5. Verificar os números reais

```bash
kubectl -n data exec deploy/postgres -- psql -U postgres -d warehouse -c "
  SELECT count(*) AS arquivos, sum(row_count) AS linhas_brutas FROM raw.ingestion_runs;"
kubectl -n data exec deploy/postgres -- psql -U postgres -d warehouse -c "
  SELECT count(*) AS linhas_mart FROM marts.fct_mercado_cnpj;"
kubectl -n data exec deploy/postgres -- psql -U postgres -d warehouse -c "
  SELECT uf_grupo, estabelecimentos, ativos, empresas_distintas, conflitos_empresa,
         round(pct_ativos::numeric, 2) AS pct_ativos
  FROM marts.dim_uf_resumo ORDER BY estabelecimentos DESC LIMIT 10;"
```

Top 10 UFs medidos em `2026-11` (`28` grupos no total):

| UF | Estabelecimentos | Ativos | Empresas distintas | Conflitos | % Ativos |
|---|---:|---:|---:|---:|---:|
| SP | 21.537.441 | 8.832.151 | 20.570.599 | 51 | 41,01% |
| MG | 8.042.946 | 2.974.449 | 7.750.829 | 0 | 36,98% |
| RJ | 6.298.976 | 2.339.292 | 6.101.641 | 0 | 37,14% |
| PR | 5.068.486 | 2.033.942 | 4.877.285 | 0 | 40,13% |
| RS | 5.049.669 | 1.777.043 | 4.821.526 | 0 | 35,19% |
| BA | 3.659.943 | 1.292.930 | 3.522.827 | 0 | 35,33% |
| SC | 3.639.756 | 1.570.219 | 3.493.669 | 0 | 43,14% |
| GO | 2.698.774 | 1.073.041 | 2.615.658 | 0 | 39,76% |
| PE | 2.218.642 | 757.574 | 2.135.388 | 0 | 34,15% |
| CE | 2.111.819 | 771.102 | 2.037.131 | 0 | 36,51% |

Os `51` conflitos de SP são o único grupo com `empresas_distintas` menor que o total de estabelecimentos ativos na mesma UF — é o `int_empresas_consenso` resolvendo `cnpj_basico` que aparece com mais de uma razão social na base real.

### 6. Voltar ao perfil de aula

```bash
uv run cnpj-lab up --modules warehouse   # reaplica infra/warehouse/postgres.yaml
helm upgrade airflow apache-airflow/airflow -n airflow --reuse-values \
  -f infra/airflow/values.yaml
uv run cnpj-lab down                      # ou derruba tudo e recomeça do demo
```

As evidências desta execução (contagens, queries e métricas coletadas) estão em [EVIDENCE/run-real-receita.md](EVIDENCE/run-real-receita.md).

---

## Evidências Visuais (Capturas de Tela)

As 6 capturas de tela validadas no ambiente estão disponíveis em `EVIDENCE/screenshots/`:

- [airflow-dags.png](EVIDENCE/screenshots/airflow-dags.png) — Lista de DAGs no Airflow 3 (`3.4.0`).
- [airflow-cnpj-graph.png](EVIDENCE/screenshots/airflow-cnpj-graph.png) — Grafo da `cnpj_pipeline` com Dynamic Task Mapping e `DbtTaskGroup` (`ExecutionMode.WATCHER`).
- [airflow-backfills.png](EVIDENCE/screenshots/airflow-backfills.png) — Tela nativa de Backfills do Airflow 3.
- [airflow-assets.png](EVIDENCE/screenshots/airflow-assets.png) — Grafo de `Asset` conectando `cnpj_pipeline` → `cnpj_mart_metrics`.
- [whodb-mart-select.png](EVIDENCE/screenshots/whodb-mart-select.png) — Consulta SQL ao vivo no WhoDB (`marts.fct_mercado_cnpj`, 4 meses = `8000` estabelecimentos).
- [grafana-dashboard.png](EVIDENCE/screenshots/grafana-dashboard.png) — Dashboard `cnpj-demo` no Grafana (`2 K` / `1 K` / `2`).
