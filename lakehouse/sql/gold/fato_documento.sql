SELECT linha_hash, ocorrencia,
       cod_emenda AS cod_emenda_key, cod_documento, data_documento, fase,
       coalesce(vl_fase, 0)              AS valor,
       coalesce(uf_aplicacao, 'ND')      AS uf,
       cod_favorecido, favorecido, tipo_favorecido, orgao,
       coalesce(elemento_despesa, 'Não informado') AS elemento_despesa
FROM silver_documento
