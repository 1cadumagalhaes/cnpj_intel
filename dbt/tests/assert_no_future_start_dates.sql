SELECT
    compet_month,
    cnpj_completo,
    data_inicio_atividade,
    data_referencia,
    idade_anos
FROM {{ ref('int_estabelecimentos_enriquecidos') }}
WHERE idade_anos < 0
