"""Asset-scheduled observability DAG emitting CNPJ mart gauges to StatsD."""

from __future__ import annotations

import os
import socket
from datetime import UTC, datetime, timedelta

from airflow.sdk import Asset, dag, task

from cnpj_intel.db import build_warehouse_dsn, open_connection
from cnpj_intel.k8s import LIGHT

CNPJ_MART_ASSET = Asset(
    "postgres://postgres.data.svc.cluster.local:5432/warehouse/marts/fct_mercado_cnpj"
)


def _send_statsd_gauges(host: str, port: int, gauges: dict[str, int]) -> None:
    payload = "\n".join(f"{metric}:{value}|g" for metric, value in gauges.items()).encode("utf-8")
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.sendto(payload, (host, port))


@dag(
    dag_id="cnpj_mart_metrics",
    description="Publish latest CNPJ mart volume and conflict gauges to StatsD.",
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    schedule=[CNPJ_MART_ASSET],
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=20),
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=15),
        "retry_exponential_backoff": True,
        "execution_timeout": timedelta(minutes=15),
    },
    tags=["cnpj", "assets", "observability"],
)
def cnpj_mart_metrics() -> None:
    @task(executor_config=LIGHT)
    def emit_mart_metrics() -> dict[str, int | str]:
        dsn = build_warehouse_dsn()
        with open_connection(dsn) as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    compet_month,
                    COALESCE(SUM(estabelecimentos), 0)::bigint,
                    COALESCE(SUM(empresas_distintas), 0)::bigint,
                    COALESCE(SUM(conflitos_empresa), 0)::bigint
                FROM marts.fct_mercado_cnpj
                GROUP BY compet_month
                ORDER BY compet_month DESC
                LIMIT 1
                """
            )
            row = cur.fetchone()
            if row is None or int(row[1]) == 0:
                raise ValueError("marts.fct_mercado_cnpj has no rows to publish")

            month = str(row[0])
            estabelecimentos = int(row[1])
            conflitos = int(row[3])

            cur.execute(
                """
                SELECT COUNT(DISTINCT cnpj_basico)::bigint
                FROM intermediate.int_estabelecimentos_enriquecidos
                WHERE compet_month = %s
                """,
                (month,),
            )
            distinct_row = cur.fetchone()
            empresas_distintas = int(distinct_row[0]) if distinct_row is not None else int(row[2])

        gauges = {
            "cnpj_pipeline_mart_estabelecimentos": estabelecimentos,
            "cnpj_pipeline_mart_empresas_distintas": empresas_distintas,
            "cnpj_pipeline_mart_conflitos": conflitos,
        }
        statsd_host = os.getenv("STATSD_HOST", "airflow-statsd.airflow.svc")
        statsd_port = int(os.getenv("STATSD_PORT", "9125"))
        _send_statsd_gauges(statsd_host, statsd_port, gauges)

        return {
            "month": month,
            "estabelecimentos": estabelecimentos,
            "empresas_distintas": empresas_distintas,
            "conflitos": conflitos,
        }

    emit_mart_metrics()


cnpj_mart_metrics()
