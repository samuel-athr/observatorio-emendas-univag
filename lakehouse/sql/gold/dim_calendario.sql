SELECT d AS data, year(d) AS ano, month(d) AS mes,
       date_format(d, 'yyyy-MM') AS ano_mes, quarter(d) AS trimestre,
       element_at(array('jan','fev','mar','abr','mai','jun','jul','ago','set','out','nov','dez'),month(d)) AS nome_mes
FROM (SELECT explode(sequence(inicio_janela,make_date(year(data_referencia)+1,12,31),INTERVAL 1 DAY)) AS d FROM gold_parametros) calendario
