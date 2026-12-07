SELECT cod_emenda AS cod_emenda_key, apoiador, CAST(dt_apoio AS DATE) AS dt_apoio,
       dt_retirada_apoio IS NOT NULL AS apoio_retirado, vl_empenhado, vl_cancelado, vl_pago
FROM silver_apoiamento
