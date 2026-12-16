SELECT
    compet_month,
    source_file,
    trim(cnpj_basico) AS cnpj_basico,
    trim(cnpj_ordem) AS cnpj_ordem,
    trim(cnpj_dv) AS cnpj_dv,
    trim(identificador_matriz_filial) AS identificador_matriz_filial,
    trim(situacao_cadastral) AS situacao_cadastral,
    CASE
        WHEN trim(data_inicio_atividade) ~ '^[0-9]{8}$' THEN
            CASE
                WHEN substr(trim(data_inicio_atividade), 1, 4)::integer BETWEEN 1800 AND 2100
                    AND substr(trim(data_inicio_atividade), 5, 2)::integer BETWEEN 1 AND 12
                    AND substr(trim(data_inicio_atividade), 7, 2)::integer BETWEEN 1 AND (
                        CASE
                            WHEN substr(trim(data_inicio_atividade), 5, 2)::integer IN (4, 6, 9, 11) THEN 30
                            WHEN substr(trim(data_inicio_atividade), 5, 2)::integer = 2 THEN
                                CASE
                                    WHEN (
                                        substr(trim(data_inicio_atividade), 1, 4)::integer % 400 = 0
                                        OR (
                                            substr(trim(data_inicio_atividade), 1, 4)::integer % 4 = 0
                                            AND substr(trim(data_inicio_atividade), 1, 4)::integer % 100 <> 0
                                        )
                                    ) THEN 29
                                    ELSE 28
                                END
                            ELSE 31
                        END
                    )
                THEN to_date(trim(data_inicio_atividade), 'YYYYMMDD')
                ELSE NULL
            END
        ELSE NULL
    END AS data_inicio_atividade,
    nullif(trim(cnae_fiscal_principal), '') AS cnae_fiscal_principal,
    nullif(upper(trim(uf)), '') AS uf,
    nullif(trim(municipio_codigo), '') AS municipio_codigo,
    loaded_at
FROM {{ source('raw', 'estabelecimentos') }}
