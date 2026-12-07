WITH base AS (
  SELECT cod_emenda_key, coorte, dt_primeiro_empenho AS e0, vl_empenhado_docs AS emp
  FROM gold_fato_emenda_prazo WHERE coorte_valida AND vl_empenhado_docs > 0
), pay AS (
  SELECT b.cod_emenda_key,
         CAST(ceil(greatest(timestampdiff(DAY, b.e0, d.data_documento), 0) / 30.0) AS INT) AS off,
         sum(d.vl_fase) AS v
  FROM silver_documento d JOIN base b ON b.cod_emenda_key = d.cod_emenda
  WHERE d.fase = 'Pagamento' GROUP BY 1, 2
), grid AS (
  SELECT b.cod_emenda_key, b.coorte, b.e0, b.emp, m.m
  FROM base b, range(0, 48) m(m)
  WHERE b.e0 + CAST(m.m * 30 AS INTEGER) <= (SELECT data_referencia FROM gold_parametros)
), g AS (
  SELECT grid.*, sum(coalesce(p.v, 0)) OVER (PARTITION BY grid.cod_emenda_key ORDER BY grid.m
                                             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS pago_acum
  FROM grid LEFT JOIN pay p ON p.cod_emenda_key = grid.cod_emenda_key AND p.off = grid.m
)
SELECT coorte, m AS periodo_30d, m * 30 AS dias_apos_empenho,
       count(*) AS qtd_emendas, sum(emp) AS vl_empenhado, sum(pago_acum) AS vl_pago_acum,
       round(CAST(sum(pago_acum) AS DOUBLE) / CAST(sum(emp) AS DOUBLE), 4) AS pct_pago_acum
FROM g GROUP BY 1, 2 HAVING count(*) >= 30 ORDER BY 1, 2
