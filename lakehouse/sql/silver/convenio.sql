SELECT
  ncode(`Código da Emenda`)          AS cod_emenda,
  ncode(`Código Função`)             AS cod_funcao,
  ntxt(`Nome Função`)                AS funcao,
  ntxt(`Nome Subfunção`)             AS subfuncao,
  ntxt(`Localidade do gasto`)        AS localidade,
  dte(`Data Publicação Convênio`)    AS dt_publicacao,
  ntxt(`Convenente`)                 AS convenente,
  ntxt(`Objeto Convênio`)            AS objeto,
  trim(`Número Convênio`)            AS num_convenio,
  to_money(`Valor Convênio`)            AS vl_convenio,
  _arquivo_origem, _lote_id, _data_carga
FROM bronze_convenios
