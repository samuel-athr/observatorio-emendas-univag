"""
GOLD — modelo estrela para o Power BI + métricas de prazo e risco.

Dimensões: dim_emenda, dim_uf, dim_calendario
Fatos:     fato_execucao (macro), fato_documento (eventos), fato_emenda_prazo (1 linha/emenda),
           fato_plano_te, fato_parceria, fato_apoio, coorte_curva (curva de execução)
Apoio:     parametros (data de referência), qualidade_regras

Regras de negócio importantes:
 * Data de referência = última data de documento disponível (não "hoje"), para ser reprodutível.
 * Métricas de prazo usam o início da cobertura anual dos documentos (coorte_valida).
 * Nunca somar fato_execucao com fato_documento: são o MESMO dinheiro em níveis diferentes.
"""
import duckdb, os, shutil

LAKE = os.environ.get("LAKE_DIR", "/home/claude/lake")
os.makedirs(f"{LAKE}/gold", exist_ok=True)
con = duckdb.connect()
con.execute("PRAGMA memory_limit='800MB'; PRAGMA threads=1;")
S = lambda t: f"read_parquet('{LAKE}/silver/{t}.parquet')"
G = lambda t: f"read_parquet('{LAKE}/gold/{t}.parquet')"


def save(nome, sql):
    con.execute(f"COPY ({sql}) TO '{LAKE}/gold/{nome}.parquet' (FORMAT PARQUET, COMPRESSION SNAPPY)")
    n = con.execute(f"SELECT count(*) FROM {G(nome)}").fetchone()[0]
    print(f"[gold] {nome:18s} {n:>10,d} linhas")


# ---------------------------------------------------------------- parâmetros
save("parametros", f"""
SELECT max(data_documento) AS data_referencia,
       make_date(min(ano_arquivo),1,1) AS inicio_janela,
       now()               AS gerado_em
FROM {S('documento')}""")
con.execute(f"CREATE TEMP TABLE ref AS SELECT data_referencia, inicio_janela FROM {G('parametros')}")

# ---------------------------------------------------------------- dim_uf
save("dim_uf", f"""
SELECT uf, any_value(uf_nome) AS uf_nome, any_value(regiao) AS regiao
FROM {S('emenda')} WHERE uf IS NOT NULL GROUP BY uf
UNION ALL SELECT 'ND', 'Não informado / Nacional', 'Não informado'
""")

# ---------------------------------------------------------------- dim_calendario
save("dim_calendario", """
SELECT d::DATE AS data, year(d) AS ano, month(d) AS mes,
       strftime(d, '%Y-%m') AS ano_mes, quarter(d) AS trimestre,
       ['jan','fev','mar','abr','mai','jun','jul','ago','set','out','nov','dez'][month(d)] AS nome_mes
FROM generate_series((SELECT inicio_janela FROM ref), (SELECT make_date(year(data_referencia)::INT+1,12,31) FROM ref), INTERVAL 1 DAY) t(d)
""")

# ---------------------------------------------------------------- dim_emenda
# 1 linha por emenda. Emendas sem código (≤2020) ganham chave sintética 'SC-...'.
# Conflitos de atributo (58 códigos) resolvidos pela linha de maior valor empenhado.
save("dim_emenda", f"""
WITH macro AS (
  SELECT coalesce(cod_emenda, 'SC-' || substr(emenda_sk, 1, 12)) AS cod_emenda_key,
         cod_emenda IS NOT NULL AS tem_codigo, *
  FROM {S('emenda')}
), m AS (
  SELECT cod_emenda_key,
         any_value(tem_codigo)                   AS tem_codigo,
         arg_max(ano_emenda, vl_empenhado)       AS ano_emenda,
         arg_max(tipo_emenda, vl_empenhado)      AS tipo_emenda,
         arg_max(cod_autor, vl_empenhado)        AS cod_autor,
         arg_max(autor, vl_empenhado)            AS autor,
         arg_max(numero_emenda, vl_empenhado)    AS numero_emenda,
         arg_max(possui_apoiador, vl_empenhado)  AS possui_apoiador,
         'Base macro'                            AS origem
  FROM macro GROUP BY 1
), outros AS (
  SELECT cod_emenda AS cod, ano_emenda AS ano, tipo_emenda AS tipo, autor, cod_autor FROM {S('documento')} WHERE cod_emenda IS NOT NULL
  UNION ALL SELECT cod_emenda, NULL, NULL, autor, NULL FROM {S('plano_te')}   WHERE cod_emenda IS NOT NULL
  UNION ALL SELECT cod_emenda, NULL, NULL, autor, NULL FROM {S('parceria')}   WHERE cod_emenda IS NOT NULL
  UNION ALL SELECT cod_emenda, ano_emenda, tipo_emenda, autor, NULL FROM {S('apoiamento')} WHERE cod_emenda IS NOT NULL
), extra AS (
  SELECT cod AS cod_emenda_key, true AS tem_codigo, max(ano) AS ano_emenda, max(tipo) AS tipo_emenda,
         max(cod_autor) AS cod_autor, max(autor) AS autor, NULL::VARCHAR AS numero_emenda,
         NULL::VARCHAR AS possui_apoiador, 'Fora da base macro' AS origem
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
""")

# ---------------------------------------------------------------- fato_execucao (macro)
save("fato_execucao", f"""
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
FROM {S('emenda')}
""")

# ---------------------------------------------------------------- fato_documento (eventos)
save("fato_documento", f"""
SELECT linha_hash, ocorrencia,
       cod_emenda AS cod_emenda_key, cod_documento, data_documento, fase,
       coalesce(vl_fase, 0)              AS valor,
       coalesce(uf_aplicacao, 'ND')      AS uf,
       cod_favorecido, favorecido, tipo_favorecido, orgao,
       coalesce(elemento_despesa, 'Não informado') AS elemento_despesa
FROM {S('documento')}
""")

# ---------------------------------------------------------------- fato_emenda_prazo (1 linha por emenda)
save("fato_emenda_prazo", f"""
WITH e AS (
  SELECT cod_emenda AS cod_emenda_key,
    min(data_documento) FILTER (WHERE fase = 'Empenho')                         AS dt_primeiro_empenho,
    min(data_documento) FILTER (WHERE fase = 'Liquidação')                      AS dt_primeira_liquidacao,
    min(data_documento) FILTER (WHERE fase = 'Pagamento' AND vl_fase > 0)       AS dt_primeiro_pagamento,
    max(data_documento) FILTER (WHERE fase = 'Pagamento' AND vl_fase > 0)       AS dt_ultimo_pagamento,
    count(DISTINCT cod_documento) FILTER (WHERE fase = 'Empenho')               AS qtd_empenhos,
    coalesce(sum(vl_fase) FILTER (WHERE fase = 'Empenho'), 0)                   AS vl_empenhado_docs,
    coalesce(sum(vl_fase) FILTER (WHERE fase = 'Pagamento'), 0)                 AS vl_pago_docs
  FROM {S('documento')} WHERE cod_emenda IS NOT NULL GROUP BY 1
), x AS (
  SELECT e.*, d.ano_emenda, d.tipo_curto,
         (d.ano_emenda >= (SELECT year(inicio_janela) FROM ref) AND e.dt_primeiro_empenho >= (SELECT inicio_janela FROM ref)) AS coorte_valida,
         year(e.dt_primeiro_empenho) AS coorte,
         CASE WHEN vl_empenhado_docs <= 0 THEN NULL
              WHEN vl_pago_docs >= 0.99 * vl_empenhado_docs THEN 'Pago integral'
              WHEN vl_pago_docs > 0 THEN 'Pago parcial' ELSE 'Sem pagamento' END AS status_execucao
  FROM e JOIN {G('dim_emenda')} d USING (cod_emenda_key)
)
SELECT x.*,
  CASE WHEN vl_empenhado_docs > 0 THEN
       CAST(round(CAST(vl_pago_docs / vl_empenhado_docs AS DECIMAL(38,14)), 4) AS DOUBLE)
  END AS pct_pago,
  date_diff('day', dt_primeiro_empenho, dt_primeira_liquidacao)   AS dias_emp_liq,
  date_diff('day', dt_primeira_liquidacao, dt_primeiro_pagamento) AS dias_liq_pag,
  date_diff('day', dt_primeiro_empenho, dt_primeiro_pagamento)    AS dias_emp_pag,
  CASE WHEN status_execucao IN ('Pago parcial','Sem pagamento')
       THEN date_diff('day', dt_primeiro_empenho, (SELECT data_referencia FROM ref)) END AS dias_em_aberto,
  CASE WHEN status_execucao IN ('Pago parcial','Sem pagamento') THEN
       CASE WHEN date_diff('day', dt_primeiro_empenho, (SELECT data_referencia FROM ref)) <= 90  THEN '1. até 90 dias'
            WHEN date_diff('day', dt_primeiro_empenho, (SELECT data_referencia FROM ref)) <= 180 THEN '2. 91–180 dias'
            WHEN date_diff('day', dt_primeiro_empenho, (SELECT data_referencia FROM ref)) <= 365 THEN '3. 181–365 dias'
            ELSE '4. mais de 1 ano' END END AS faixa_aging
FROM x
""")

# ---------------------------------------------------------------- coorte_curva
# % do empenhado pago X dias após o 1º empenho, por coorte (ano do 1º empenho).
# Só entram emendas JÁ OBSERVÁVEIS naquele ponto (evita viés de censura à direita).
save("coorte_curva", f"""
WITH base AS (
  SELECT cod_emenda_key, coorte, dt_primeiro_empenho AS e0, vl_empenhado_docs AS emp
  FROM {G('fato_emenda_prazo')} WHERE coorte_valida AND vl_empenhado_docs > 0
), pay AS (
  SELECT b.cod_emenda_key,
         CAST(ceil(greatest(date_diff('day', b.e0, d.data_documento), 0) / 30.0) AS INT) AS off,
         sum(d.vl_fase) AS v
  FROM {S('documento')} d JOIN base b ON b.cod_emenda_key = d.cod_emenda
  WHERE d.fase = 'Pagamento' GROUP BY 1, 2
), grid AS (
  SELECT b.cod_emenda_key, b.coorte, b.e0, b.emp, m.m
  FROM base b, generate_series(0, 47) m(m)
  WHERE b.e0 + CAST(m.m * 30 AS INTEGER) <= (SELECT data_referencia FROM ref)
), g AS (
  SELECT grid.*, sum(coalesce(p.v, 0)) OVER (PARTITION BY grid.cod_emenda_key ORDER BY grid.m
                                             ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS pago_acum
  FROM grid LEFT JOIN pay p ON p.cod_emenda_key = grid.cod_emenda_key AND p.off = grid.m
)
SELECT coorte, m AS periodo_30d, m * 30 AS dias_apos_empenho,
       count(*) AS qtd_emendas, sum(emp) AS vl_empenhado, sum(pago_acum) AS vl_pago_acum,
       round(sum(pago_acum) / sum(emp), 4) AS pct_pago_acum
FROM g GROUP BY 1, 2 HAVING count(*) >= 30 ORDER BY 1, 2
""")

# ---------------------------------------------------------------- fato_plano_te
save("fato_plano_te", f"""
SELECT cod_emenda AS cod_emenda_key, coalesce(uf, 'ND') AS uf, programa, beneficiario,
       situacao_plano, situacao_acao, vl_plano,
       situacao_plano LIKE 'Legado%' AS plano_legado,
       CASE WHEN situacao_acao IN ('IMPEDIDO', 'IMPEDIDO_REJEICAO_PLANO_TRABALHO') THEN 'Impedido'
            WHEN situacao_acao = 'AGUARDANDO_CONCLUSAO_PLANO_TRABALHO' THEN 'Aguardando conclusão'
            WHEN situacao_acao = 'CIENTE' THEN 'Ciente (regular)'
            ELSE 'Outros' END AS resultado_acao
FROM {S('plano_te')}
""")

# ---------------------------------------------------------------- fato_parceria (prazo de execução)
save("fato_parceria", f"""
SELECT cod_emenda AS cod_emenda_key, cod_parceria, situacao, coalesce(uf, 'ND') AS uf, municipio,
       beneficiario, dt_inicio, dt_fim, vl_parceria,
       dt_fim < (SELECT data_referencia FROM ref) AS prazo_vencido,
       greatest(date_diff('day', dt_fim, (SELECT data_referencia FROM ref)), 0) AS dias_prazo_vencido,
       CASE WHEN dt_fim < (SELECT data_referencia FROM ref)                         THEN '1. Vencido'
            WHEN dt_fim <= (SELECT data_referencia FROM ref) + 30                   THEN '2. Vence em até 30 dias'
            WHEN dt_fim <= (SELECT data_referencia FROM ref) + 90                   THEN '3. Vence em 31–90 dias'
            WHEN dt_fim <= (SELECT data_referencia FROM ref) + 365                  THEN '4. Vence em 91–365 dias'
            ELSE '5. Mais de 1 ano' END AS faixa_prazo
FROM {S('parceria')}
""")

# ---------------------------------------------------------------- fato_apoio
save("fato_apoio", f"""
SELECT cod_emenda AS cod_emenda_key, apoiador, dt_apoio::DATE AS dt_apoio,
       dt_retirada_apoio IS NOT NULL AS apoio_retirado, vl_empenhado, vl_cancelado, vl_pago
FROM {S('apoiamento')}
""")

# ---------------------------------------------------------------- qualidade
shutil.copy(f"{LAKE}/controle/qualidade_regras.csv", f"{LAKE}/gold/qualidade_regras.csv")

# ================================================================ VALIDAÇÃO DO MODELO
print("\n=== VALIDAÇÃO ===")
q = lambda s: con.execute(s).fetchall()
print("PK dim_emenda duplicada:", q(f"SELECT count(*) - count(DISTINCT cod_emenda_key) FROM {G('dim_emenda')}")[0][0])
print("PK dim_uf duplicada:    ", q(f"SELECT count(*) - count(DISTINCT uf) FROM {G('dim_uf')}")[0][0])
for fato in ["fato_execucao", "fato_documento", "fato_emenda_prazo", "fato_plano_te", "fato_parceria", "fato_apoio"]:
    orf = q(f"SELECT count(*) FROM {G(fato)} WHERE cod_emenda_key IS NOT NULL AND cod_emenda_key NOT IN (SELECT cod_emenda_key FROM {G('dim_emenda')})")[0][0]
    nul = q(f"SELECT count(*) FROM {G(fato)} WHERE cod_emenda_key IS NULL")[0][0]
    print(f"FK {fato:18s} -> dim_emenda: órfãos={orf}  nulos={nul}")
for fato in ["fato_execucao", "fato_documento", "fato_plano_te", "fato_parceria"]:
    orf = q(f"SELECT uf, count(*) FROM {G(fato)} WHERE uf NOT IN (SELECT uf FROM {G('dim_uf')}) GROUP BY 1 ORDER BY 2 DESC LIMIT 5")
    print(f"FK {fato:18s} -> dim_uf: UFs sem correspondência={orf}")
print("emenda_sk repetida em fato_execucao:", q(f"SELECT count(*) - count(DISTINCT emenda_sk) FROM {G('fato_execucao')}")[0][0])
print("\nReconciliação fato_execucao x Silver (R$):",
      q(f"SELECT (SELECT sum(vl_empenhado) FROM {G('fato_execucao')}) - (SELECT sum(vl_empenhado) FROM {S('emenda')})")[0][0])
print("\nPrazos (coorte válida) — dias, mediana / p90 / nulos:")
print(con.execute(f"""SELECT 'emp→liq' etapa, median(dias_emp_liq) med, quantile_cont(dias_emp_liq,0.9) p90, sum(CASE WHEN dias_emp_liq<0 THEN 1 ELSE 0 END) negativos, count(dias_emp_liq) n FROM {G('fato_emenda_prazo')} WHERE coorte_valida
 UNION ALL SELECT 'liq→pag', median(dias_liq_pag), quantile_cont(dias_liq_pag,0.9), sum(CASE WHEN dias_liq_pag<0 THEN 1 ELSE 0 END), count(dias_liq_pag) FROM {G('fato_emenda_prazo')} WHERE coorte_valida
 UNION ALL SELECT 'emp→pag', median(dias_emp_pag), quantile_cont(dias_emp_pag,0.9), sum(CASE WHEN dias_emp_pag<0 THEN 1 ELSE 0 END), count(dias_emp_pag) FROM {G('fato_emenda_prazo')} WHERE coorte_valida""").df().to_string(index=False))
print("\nStatus de execução por coorte:")
print(con.execute(f"""SELECT coorte, status_execucao, count(*) emendas, round(sum(vl_empenhado_docs)/1e6,0) emp_mi FROM {G('fato_emenda_prazo')} WHERE coorte_valida GROUP BY 1,2 ORDER BY 1,2""").df().to_string(index=False))
print("\nCurva de execução (% pago acumulado) em 90/180/365/730 dias:")
print(con.execute(f"""SELECT coorte, dias_apos_empenho, qtd_emendas, pct_pago_acum FROM {G('coorte_curva')} WHERE dias_apos_empenho IN (0,90,180,360,720) ORDER BY 1,2""").df().to_string(index=False))
print("\nParcerias por faixa de prazo:")
print(con.execute(f"SELECT faixa_prazo, count(*) n, round(sum(vl_parceria)/1e6,0) valor_mi FROM {G('fato_parceria')} GROUP BY 1 ORDER BY 1").df().to_string(index=False))
