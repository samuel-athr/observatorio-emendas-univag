SELECT
  ncode(`Emenda Parlamentar`)                   AS cod_emenda,
  ntxt(`Autor da Emenda`)                       AS autor,
  ntxt(`Programa do Plano de Trabalho`)         AS programa,
  trim(`Situação do Plano de Trabalho`)         AS situacao_plano,
  ntxt(`CNPJ do Beneficiário`)                  AS cnpj_beneficiario,
  ntxt(`Beneficiário`)                          AS beneficiario,
  ntxt(`UF do Beneficiário`)                    AS uf,
  ntxt(`Plano de Ação`)                         AS plano_acao,
  trim(`Situação do Plano de Ação`)             AS situacao_acao,
  ntxt(`Detalhamento do Objeto`)                AS objeto,
  to_money(`Valor`)                                AS vl_plano,
  _arquivo_origem, _lote_id, _data_carga
FROM bronze_plano_transf_esp
