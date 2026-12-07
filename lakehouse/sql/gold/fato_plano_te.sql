SELECT cod_emenda AS cod_emenda_key, coalesce(uf, 'ND') AS uf, programa, beneficiario,
       situacao_plano, situacao_acao, vl_plano,
       situacao_plano LIKE 'Legado%' AS plano_legado,
       CASE WHEN situacao_acao IN ('IMPEDIDO', 'IMPEDIDO_REJEICAO_PLANO_TRABALHO') THEN 'Impedido'
            WHEN situacao_acao = 'AGUARDANDO_CONCLUSAO_PLANO_TRABALHO' THEN 'Aguardando conclusão'
            WHEN situacao_acao = 'CIENTE' THEN 'Ciente (regular)'
            ELSE 'Outros' END AS resultado_acao
FROM silver_plano_te
