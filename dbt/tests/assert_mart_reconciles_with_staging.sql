WITH mart_totals AS (
    SELECT
        compet_month,
        sum(estabelecimentos)::bigint AS mart_total
    FROM {{ ref('fct_mercado_cnpj') }}
    GROUP BY compet_month
),
stg_totals AS (
    SELECT
        compet_month,
        count(*)::bigint AS stg_total
    FROM {{ ref('stg_estabelecimentos') }}
    GROUP BY compet_month
)
SELECT
    coalesce(s.compet_month, m.compet_month) AS compet_month,
    coalesce(s.stg_total, 0) AS stg_total,
    coalesce(m.mart_total, 0) AS mart_total
FROM stg_totals AS s
FULL OUTER JOIN mart_totals AS m
    ON s.compet_month = m.compet_month
WHERE coalesce(s.stg_total, 0) != coalesce(m.mart_total, 0)
