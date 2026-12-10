SELECT count(*) AS mart_row_count
FROM {{ ref('fct_mercado_cnpj') }}
HAVING count(*) = 0
