WITH base AS (
    SELECT
        e.compet_month,
        e.source_file,
        e.cnpj_basico,
        e.cnpj_ordem,
        e.cnpj_dv,
        e.cnpj_basico || e.cnpj_ordem || e.cnpj_dv AS cnpj_completo,
        e.identificador_matriz_filial,
        e.situacao_cadastral,
        e.data_inicio_atividade,
        e.cnae_fiscal_principal,
        cn.descricao AS cnae_descricao,
        e.uf,
        CASE
            WHEN e.uf = 'EX' THEN 'Exterior'
            WHEN e.uf IN (
                'AC', 'AL', 'AP', 'AM', 'BA', 'CE', 'DF', 'ES', 'GO',
                'MA', 'MT', 'MS', 'MG', 'PA', 'PB', 'PR', 'PE', 'PI',
                'RJ', 'RN', 'RS', 'RO', 'RR', 'SC', 'SP', 'SE', 'TO'
            ) THEN e.uf
            ELSE 'Desconhecida'
        END AS uf_grupo,
        e.municipio_codigo,
        mu.descricao AS municipio_descricao,
        c.natureza_juridica_codigo,
        na.descricao AS natureza_juridica_descricao,
        c.porte_empresa_codigo,
        (c.cnpj_basico IS NOT NULL) AS empresa_vinculada,
        coalesce(c.empresa_conflito, false) AS empresa_conflito,
        (to_date(e.compet_month || '-01', 'YYYY-MM-DD') + interval '1 month - 1 day')::date AS data_referencia,
        e.loaded_at
    FROM {{ ref('stg_estabelecimentos') }} AS e
    LEFT JOIN {{ ref('int_empresas_consenso') }} AS c
        ON e.compet_month = c.compet_month
        AND e.cnpj_basico = c.cnpj_basico
    LEFT JOIN {{ ref('stg_cnaes') }} AS cn
        ON e.compet_month = cn.compet_month
        AND e.cnae_fiscal_principal = cn.codigo
    LEFT JOIN {{ ref('stg_municipios') }} AS mu
        ON e.compet_month = mu.compet_month
        AND e.municipio_codigo = mu.codigo
    LEFT JOIN {{ ref('stg_naturezas') }} AS na
        ON e.compet_month = na.compet_month
        AND c.natureza_juridica_codigo = na.codigo
),
com_idade AS (
    SELECT
        *,
        CASE
            WHEN data_inicio_atividade IS NULL THEN NULL
            ELSE extract(year FROM age(data_referencia, data_inicio_atividade))::integer
        END AS idade_anos
    FROM base
)
SELECT
    compet_month,
    source_file,
    cnpj_basico,
    cnpj_ordem,
    cnpj_dv,
    cnpj_completo,
    identificador_matriz_filial,
    situacao_cadastral,
    data_inicio_atividade,
    data_referencia,
    idade_anos,
    CASE
        WHEN idade_anos IS NULL THEN 'Desconhecida'
        WHEN idade_anos < 0 THEN 'Futura/Invalida'
        WHEN idade_anos < 1 THEN '<1 ano'
        WHEN idade_anos < 5 THEN '1-4 anos'
        WHEN idade_anos < 10 THEN '5-9 anos'
        ELSE '10+ anos'
    END AS faixa_idade,
    cnae_fiscal_principal,
    cnae_descricao,
    uf,
    uf_grupo,
    municipio_codigo,
    municipio_descricao,
    natureza_juridica_codigo,
    natureza_juridica_descricao,
    porte_empresa_codigo,
    empresa_vinculada,
    empresa_conflito,
    loaded_at
FROM com_idade
