SELECT
    compet_month,
    source_file,
    trim(cnpj_basico) AS cnpj_basico,
    nullif(trim(natureza_juridica_codigo), '') AS natureza_juridica_codigo,
    nullif(trim(porte_empresa_codigo), '') AS porte_empresa_codigo,
    loaded_at
FROM {{ source('raw', 'empresas') }}
