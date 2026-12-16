SELECT DISTINCT ON (compet_month, trim(codigo))
    compet_month,
    trim(codigo) AS codigo,
    trim(descricao) AS descricao,
    loaded_at
FROM {{ source('raw', 'municipios') }}
ORDER BY compet_month, trim(codigo), loaded_at DESC
