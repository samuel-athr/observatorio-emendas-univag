WITH e AS (
  SELECT cod_emenda AS cod_emenda_key,
    min(data_documento) FILTER (WHERE fase = 'Empenho')                         AS dt_primeiro_empenho,
    min(data_documento) FILTER (WHERE fase = 'Liquidação')                      AS dt_primeira_liquidacao,
    min(data_documento) FILTER (WHERE fase = 'Pagamento' AND vl_fase > 0)       AS dt_primeiro_pagamento,
    max(data_documento) FILTER (WHERE fase = 'Pagamento' AND vl_fase > 0)       AS dt_ultimo_pagamento,
    count(DISTINCT CASE WHEN fase = 'Empenho' THEN cod_documento END)          AS qtd_empenhos,
    coalesce(sum(vl_fase) FILTER (WHERE fase = 'Empenho'), 0)                   AS vl_empenhado_docs,
    coalesce(sum(vl_fase) FILTER (WHERE fase = 'Pagamento'), 0)                 AS vl_pago_docs
  FROM silver_documento WHERE cod_emenda IS NOT NULL GROUP BY 1
), x AS (
  SELECT e.*, d.ano_emenda, d.tipo_curto,
         (d.ano_emenda >= year((SELECT inicio_janela FROM gold_parametros)) AND e.dt_primeiro_empenho >= (SELECT inicio_janela FROM gold_parametros)) AS coorte_valida,
         year(e.dt_primeiro_empenho) AS coorte,
         CASE WHEN vl_empenhado_docs <= 0 THEN NULL
              WHEN vl_pago_docs >= 0.99 * vl_empenhado_docs THEN 'Pago integral'
              WHEN vl_pago_docs > 0 THEN 'Pago parcial' ELSE 'Sem pagamento' END AS status_execucao
  FROM e JOIN gold_dim_emenda d USING (cod_emenda_key)
)
SELECT x.*,
  CASE WHEN vl_empenhado_docs > 0 THEN round(CAST(vl_pago_docs AS DOUBLE) / CAST(vl_empenhado_docs AS DOUBLE), 4) END AS pct_pago,
  timestampdiff(DAY, dt_primeiro_empenho, dt_primeira_liquidacao)   AS dias_emp_liq,
  timestampdiff(DAY, dt_primeira_liquidacao, dt_primeiro_pagamento) AS dias_liq_pag,
  timestampdiff(DAY, dt_primeiro_empenho, dt_primeiro_pagamento)    AS dias_emp_pag,
  CASE WHEN status_execucao IN ('Pago parcial','Sem pagamento')
       THEN timestampdiff(DAY, dt_primeiro_empenho, (SELECT data_referencia FROM gold_parametros)) END AS dias_em_aberto,
  CASE WHEN status_execucao IN ('Pago parcial','Sem pagamento') THEN
       CASE WHEN timestampdiff(DAY, dt_primeiro_empenho, (SELECT data_referencia FROM gold_parametros)) <= 90  THEN '1. até 90 dias'
            WHEN timestampdiff(DAY, dt_primeiro_empenho, (SELECT data_referencia FROM gold_parametros)) <= 180 THEN '2. 91–180 dias'
            WHEN timestampdiff(DAY, dt_primeiro_empenho, (SELECT data_referencia FROM gold_parametros)) <= 365 THEN '3. 181–365 dias'
            ELSE '4. mais de 1 ano' END END AS faixa_aging
FROM x
