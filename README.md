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
| `aula-05` | Aula 5 | `Asset` (`CNPJ_MART_ASSET` → `cnpj_mart_metrics`), observabilidade (`Prometheus`, `kube-state-metrics`, `Grafana` com 3 dashboards + alertas), CI completo e GitOps com Argo CD |
| `aula-06` | Aula 6 | Argo Workflows (`workflow-smoke.yaml` + RBAC), autoscaling orientado a eventos com KEDA (`0 → 2 → 0` em `keda_queue`) e documentação consolidada (`DESIGN.md` e `GUIA.md`) |

## Pré-requisitos locais (Linux e Windows WSL2)

- Python 3.13 + [`uv`](https://docs.astral.sh/uv/)
- Docker Engine (Linux) ou Docker Desktop integrado ao Ubuntu no WSL2 (projeto clonado no filesystem Linux `ext4`, nunca em `/mnt/c`)
- `kubectl`, `helm`, `k3d` v5.9+ (nas branches `aula-02` em diante; use `uv run cnpj-lab preflight` para diagnosticar seu ambiente; instale as ferramentas Linux com `bash tools/wsl/install-all.sh`)

Consulte as **Issues**, **Milestones**, **Pull Requests** encadeados e o **GitHub Project** deste repositório para acompanhar cada entrega.
