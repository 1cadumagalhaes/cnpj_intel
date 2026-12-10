SELECT
    compet_month,
    uf_grupo,
    cnae_fiscal_principal,
    cnae_descricao,
    situacao_cadastral,
    identificador_matriz_filial,
    porte_empresa_codigo,
    faixa_idade,
    count(*)::bigint AS estabelecimentos,
    count(*) FILTER (WHERE situacao_cadastral = '02')::bigint AS ativos,
    count(DISTINCT cnpj_basico)::bigint AS empresas_distintas,
    count(*) FILTER (WHERE empresa_conflito)::bigint AS conflitos_empresa,
    count(*) FILTER (WHERE NOT empresa_vinculada)::bigint AS sem_empresa
FROM {{ ref('int_estabelecimentos_enriquecidos') }}
GROUP BY
    compet_month,
    uf_grupo,
    cnae_fiscal_principal,
    cnae_descricao,
    situacao_cadastral,
    identificador_matriz_filial,
    porte_empresa_codigo,
    faixa_idade
