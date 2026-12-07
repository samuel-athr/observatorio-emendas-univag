SELECT emenda_sk,
       coalesce(cod_emenda, 'SC-' || substr(emenda_sk, 1, 12)) AS cod_emenda_key,
       coalesce(uf, 'ND')                    AS uf,
       cod_municipio_ibge, municipio,
       coalesce(funcao, 'Não informada')     AS funcao,
       coalesce(subfuncao, 'Não informada')  AS subfuncao,
       coalesce(programa, 'Não informado')   AS programa,
       coalesce(acao, 'Não informada')       AS acao,
       vl_empenhado, vl_liquidado, vl_pago,
       vl_rap_inscritos, vl_rap_cancelados, vl_rap_pagos
FROM silver_emenda
