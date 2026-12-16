SELECT
    compet_month,
    cnpj_basico,
    CASE
        WHEN min(natureza_juridica_codigo) IS NOT DISTINCT FROM max(natureza_juridica_codigo)
            THEN min(natureza_juridica_codigo)
        ELSE NULL
    END AS natureza_juridica_codigo,
    CASE
        WHEN min(porte_empresa_codigo) IS NOT DISTINCT FROM max(porte_empresa_codigo)
            THEN min(porte_empresa_codigo)
        ELSE NULL
    END AS porte_empresa_codigo,
    (
        min(natureza_juridica_codigo) IS DISTINCT FROM max(natureza_juridica_codigo)
        OR min(porte_empresa_codigo) IS DISTINCT FROM max(porte_empresa_codigo)
    ) AS empresa_conflito,
    count(*)::bigint AS registros_origem
FROM {{ ref('stg_empresas') }}
GROUP BY compet_month, cnpj_basico
