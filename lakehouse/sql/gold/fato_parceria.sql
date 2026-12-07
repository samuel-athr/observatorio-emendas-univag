SELECT cod_emenda AS cod_emenda_key, cod_parceria, situacao, coalesce(uf, 'ND') AS uf, municipio,
       beneficiario, dt_inicio, dt_fim, vl_parceria,
       dt_fim < (SELECT data_referencia FROM gold_parametros) AS prazo_vencido,
       greatest(timestampdiff(DAY, dt_fim, (SELECT data_referencia FROM gold_parametros)), 0) AS dias_prazo_vencido,
       CASE WHEN dt_fim < (SELECT data_referencia FROM gold_parametros)                         THEN '1. Vencido'
            WHEN dt_fim <= (SELECT data_referencia FROM gold_parametros) + 30                   THEN '2. Vence em até 30 dias'
            WHEN dt_fim <= (SELECT data_referencia FROM gold_parametros) + 90                   THEN '3. Vence em 31–90 dias'
            WHEN dt_fim <= (SELECT data_referencia FROM gold_parametros) + 365                  THEN '4. Vence em 91–365 dias'
            ELSE '5. Mais de 1 ano' END AS faixa_prazo
FROM silver_parceria
