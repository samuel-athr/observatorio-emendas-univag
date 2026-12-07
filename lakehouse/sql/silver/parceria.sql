SELECT
  ncode(`Emenda Parlamentar`)            AS cod_emenda,
  ntxt(`Autor da Emenda`)                AS autor,
  trim(`Código da Parceria`)             AS cod_parceria,
  trim(`Situação da Parceria`)           AS situacao,
  ntxt(`Ente Repassador`)                AS ente_repassador,
  ntxt(`Beneficiário (Ente Recebedor)`)  AS beneficiario,
  ntxt(`UF`)                             AS uf,
  ntxt(`Município`)                      AS municipio,
  ntxt(`Objeto`)                         AS objeto,
  dte(`Início Período Execução`)         AS dt_inicio,
  dte(`Fim Período Execução`)            AS dt_fim,
  to_money(`Valor (R$)`)                    AS vl_parceria,
  _arquivo_origem, _lote_id, _data_carga
FROM bronze_parcerias
