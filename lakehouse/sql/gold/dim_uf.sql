SELECT uf, any_value(uf_nome) AS uf_nome, any_value(regiao) AS regiao
FROM silver_emenda WHERE uf IS NOT NULL GROUP BY uf
UNION ALL SELECT 'ND', 'Não informado / Nacional', 'Não informado'
