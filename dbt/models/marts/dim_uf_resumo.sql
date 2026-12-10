SELECT
    compet_month,
    uf_grupo,
    count(*)::bigint AS estabelecimentos,
    count(*) FILTER (WHERE situacao_cadastral = '02')::bigint AS ativos,
    count(DISTINCT cnpj_basico)::bigint AS empresas_distintas,
    count(*) FILTER (WHERE empresa_conflito)::bigint AS conflitos_empresa,
    round(
        100.0 * count(*) FILTER (WHERE situacao_cadastral = '02') / nullif(count(*), 0),
        2
    ) AS pct_ativos
FROM {{ ref('int_estabelecimentos_enriquecidos') }}
GROUP BY
    compet_month,
    uf_grupo
