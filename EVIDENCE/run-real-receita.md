# Evidência — run real da Receita Federal (`2026-11`)

Coletado em `2026-12-16` no cluster `k3d-cnpj-intel` (contexto `k3d-cnpj-intel`, namespace `data`).
Competência real `2026-11`, `cnpj_pipeline` com `mode="receita"`.

## 1. Execuções no Airflow

```console
$ kubectl -n data exec deploy/postgres -- psql -U postgres -d airflow -tAc \
    "select dag_id, state, start_date from dag_run order by start_date desc limit 4"
cnpj_mart_metrics | success | 2026-12-16 13:49  (reexecução manual da métrica)
cnpj_mart_metrics | success | 2026-12-10 20:40
cnpj_pipeline     | success | 2026-12-10 19:52
```

- `cnpj_pipeline` `manual__2026-12-10T19:52:15.705584+00:00`: **`success`, `37/37` tasks, `47m46s`**.
- `cnpj_mart_metrics` `asset_triggered__2026-12-10T20:40:01`: **`success`**.
- A `cnpj_mart_metrics` também roda por trigger manual (`manual__2026-12-16T13:49:31`), confirmando que os gauges sobrevivem a um restart do Prometheus desde que a DAG seja reexecutada.

## 2. Volume bruto ingerido

```console
$ kubectl -n data exec deploy/postgres -- psql -U postgres -d warehouse -tAc \
    "select count(*) from raw.ingestion_runs"
23
$ ... "select sum(row_count) from raw.ingestion_runs"
145449026
```

Tamanhos das tabelas brutas: `raw.estabelecimentos` `8772 MB`, `raw.empresas` `5633 MB`.

## 3. Banco após o build

```console
$ kubectl -n data exec deploy/postgres -- psql -U postgres -d warehouse -tAc \
    "select pg_size_pretty(pg_database_size('warehouse'))"
37 GB
```

`intermediate.int_estabelecimentos_enriquecidos` = `18 GB`; `intermediate.int_empresas_consenso` = `4628 MB`.

## 4. Mart

```console
$ kubectl -n data exec deploy/postgres -- psql -U postgres -d warehouse -tAc \
    "select count(*) from marts.fct_mercado_cnpj"
753924
$ ... "select count(*) from marts.dim_uf_resumo"
28
```

Totais agregados (os mesmos publicados no Prometheus):

| Métrica | Valor |
|---|---|
| estabelecimentos | `74.373.417` |
| estabelecimentos ativos | `28.654.378` |
| empresas distintas | `71.068.585` |
| conflitos de consenso | `51` |

## 5. Top 10 UFs em `marts.dim_uf_resumo`

```console
$ kubectl -n data exec deploy/postgres -- psql -U postgres -d warehouse -tAc \
    "select uf_grupo||'|'||estabelecimentos||'|'||ativos||'|'||empresas_distintas||'|'||conflitos_empresa||'|'||round(pct_ativos::numeric,2) from marts.dim_uf_resumo order by estabelecimentos desc limit 10"
SP|21537441|8832151|20570599|51|41.01
MG|8042946|2974449|7750829|0|36.98
RJ|6298976|2339292|6101641|0|37.14
PR|5068486|2033942|4877285|0|40.13
RS|5049669|1777043|4821526|0|35.19
BA|3659943|1292930|3522827|0|35.33
SC|3639756|1570219|3493669|0|43.14
GO|2698774|1073041|2615658|0|39.76
PE|2218642|757574|2135388|0|34.15
CE|2111819|771102|2037131|0 |36.51
```

## 6. Métricas no Prometheus

```console
$ curl -s 'http://127.0.0.1:19090/api/v1/query?query=cnpj_pipeline_mart_estabelecimentos'
{"status":"success","data":{"resultType":"vector","result":[{"metric":
{"__name__":"cnpj_pipeline_mart_estabelecimentos",
 "instance":"airflow-statsd.airflow.svc:9102","job":"airflow-statsd"},
 "value":[1797429046.642,"74373417"]}]}}
```

## 7. Tuning aplicado no cluster (fora dos manifests de aula)

```console
$ kubectl -n data get deploy postgres -o jsonpath='{...resources}'
{"limits":{"cpu":"6","memory":"6Gi"},"requests":{"cpu":"500m","memory":"1Gi"}}
$ kubectl -n data exec deploy/postgres -- psql -U postgres -tAc \
    "select name||'='||setting from pg_settings where name in ('shared_buffers','work_mem','maintenance_work_mem','max_wal_size','synchronous_commit')"
maintenance_work_mem=524288
max_wal_size=4096
shared_buffers=196608
synchronous_commit=off
work_mem=65536
$ kubectl -n airflow get deploy airflow-scheduler -o jsonpath='{...env}'
WAREHOUSE_STATEMENT_TIMEOUT_MS=1800000
CNPJ_MAX_ACTIVE_INGEST=4
DBT_THREADS=2
```

Reproduzível por `infra/warehouse/postgres-run-real.patch.yaml` e `infra/airflow/values-run-real.yaml`.
