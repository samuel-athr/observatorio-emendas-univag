WITH macro AS (
  SELECT coalesce(cod_emenda, 'SC-' || substr(emenda_sk, 1, 12)) AS cod_emenda_key,
         cod_emenda IS NOT NULL AS tem_codigo, *
  FROM silver_emenda
), m AS (
  SELECT cod_emenda_key,
         any_value(tem_codigo)                   AS tem_codigo,
         max_by(ano_emenda, named_struct('valor', vl_empenhado, 'ordem', -_ord)) FILTER (WHERE ano_emenda IS NOT NULL)       AS ano_emenda,
         max_by(tipo_emenda, named_struct('valor', vl_empenhado, 'ordem', -_ord)) FILTER (WHERE tipo_emenda IS NOT NULL)      AS tipo_emenda,
         max_by(cod_autor, named_struct('valor', vl_empenhado, 'ordem', -_ord)) FILTER (WHERE cod_autor IS NOT NULL)        AS cod_autor,
         max_by(autor, named_struct('valor', vl_empenhado, 'ordem', -_ord)) FILTER (WHERE autor IS NOT NULL)            AS autor,
         max_by(numero_emenda, named_struct('valor', vl_empenhado, 'ordem', -_ord)) FILTER (WHERE numero_emenda IS NOT NULL)    AS numero_emenda,
         max_by(possui_apoiador, named_struct('valor', vl_empenhado, 'ordem', -_ord)) FILTER (WHERE possui_apoiador IS NOT NULL)  AS possui_apoiador,
         'Base macro'                            AS origem
  FROM macro GROUP BY 1
), outros AS (
  SELECT cod_emenda AS cod, ano_emenda AS ano, tipo_emenda AS tipo, autor, cod_autor FROM silver_documento WHERE cod_emenda IS NOT NULL
  UNION ALL SELECT cod_emenda, NULL, NULL, autor, NULL FROM silver_plano_te   WHERE cod_emenda IS NOT NULL
  UNION ALL SELECT cod_emenda, NULL, NULL, autor, NULL FROM silver_parceria   WHERE cod_emenda IS NOT NULL
  UNION ALL SELECT cod_emenda, ano_emenda, tipo_emenda, autor, NULL FROM silver_apoiamento WHERE cod_emenda IS NOT NULL
), extra AS (
  SELECT cod AS cod_emenda_key, true AS tem_codigo, max(ano) AS ano_emenda, max(tipo) AS tipo_emenda,
         max(cod_autor) AS cod_autor, max(autor) AS autor, CAST(NULL AS STRING) AS numero_emenda,
         CAST(NULL AS STRING) AS possui_apoiador, 'Fora da base macro' AS origem
  FROM outros WHERE cod NOT IN (SELECT cod_emenda_key FROM m) GROUP BY cod
), u AS (SELECT * FROM m UNION ALL SELECT * FROM extra)
SELECT cod_emenda_key, tem_codigo, ano_emenda,
       coalesce(tipo_emenda, 'Não informado') AS tipo_emenda,
       CASE WHEN tipo_emenda LIKE '%Finalidade Definida%' THEN 'Individual (finalidade definida)'
            WHEN tipo_emenda LIKE '%Especiais%'           THEN 'Individual (transferência especial)'
            WHEN tipo_emenda LIKE '%Relator%'             THEN 'Relator'
            WHEN tipo_emenda LIKE '%Bancada%'             THEN 'Bancada'
            WHEN tipo_emenda LIKE '%Comiss%'              THEN 'Comissão'
            ELSE 'Não informado' END AS tipo_curto,
       cod_autor, coalesce(autor, 'Não identificado') AS autor,
       numero_emenda, possui_apoiador, origem
FROM u
