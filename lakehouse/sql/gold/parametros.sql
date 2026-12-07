SELECT max(data_documento) AS data_referencia,
       make_date(min(ano_arquivo), 1, 1)   AS inicio_janela,
       now()               AS gerado_em
FROM silver_documento
