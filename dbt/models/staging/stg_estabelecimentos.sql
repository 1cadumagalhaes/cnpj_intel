SELECT
    compet_month,
    source_file,
    trim(cnpj_basico) AS cnpj_basico,
    trim(cnpj_ordem) AS cnpj_ordem,
    trim(cnpj_dv) AS cnpj_dv,
    trim(identificador_matriz_filial) AS identificador_matriz_filial,
    trim(situacao_cadastral) AS situacao_cadastral,
    CASE
        WHEN trim(data_inicio_atividade) = '' THEN NULL
        ELSE to_date(trim(data_inicio_atividade), 'YYYYMMDD')
    END AS data_inicio_atividade,
    nullif(trim(cnae_fiscal_principal), '') AS cnae_fiscal_principal,
    nullif(upper(trim(uf)), '') AS uf,
    nullif(trim(municipio_codigo), '') AS municipio_codigo,
    loaded_at
FROM {{ source('raw', 'estabelecimentos') }}
