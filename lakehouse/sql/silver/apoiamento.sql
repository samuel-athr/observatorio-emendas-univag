SELECT
  ncode(`Código Apoiador`)                           AS cod_apoiador,
  ntxt(`Apoiador`)                                   AS apoiador,
  try_cast(`Data do Apoio` AS TIMESTAMP)             AS dt_apoio,
  try_cast(nullif(trim(`Data Retirada do Apoio`), '') AS TIMESTAMP) AS dt_retirada_apoio,
  trim(`Empenho`)                                    AS empenho,
  ncode(`Código da Emenda`)                          AS cod_emenda,
  trim(`Tipo de Emenda`)                             AS tipo_emenda,
  try_cast(`Ano da Emenda` AS INT)                   AS ano_emenda,
  ntxt(`Nome do Autor da Emenda`)                    AS autor,
  ntxt(`Localidade de aplicação do recurso`)         AS localidade,
  ntxt(`Órgão Superior`)                             AS orgao_superior,
  ntxt(`Ação`)                                       AS acao,
  to_money(`Valor Empenhado`)                           AS vl_empenhado,
  to_money(`Valor Cancelado`)                           AS vl_cancelado,
  to_money(`Valor Pago`)                                AS vl_pago,
  _arquivo_origem, _lote_id, _data_carga
FROM bronze_apoiamento
