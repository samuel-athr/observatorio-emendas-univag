"""
SILVER — dados tratados, tipados e integrados + GATE DE QUALIDADE.

Cada tabela passa por regras com severidade:
  ERRO  -> a linha vai para a QUARENTENA e não chega à Gold
  AVISO -> a linha segue, marcada em `_avisos` (e contabilizada no relatório)
O resultado de cada regra é gravado em lake/controle/qualidade_regras.parquet.
"""
import duckdb, os, json, datetime as dt

LAKE = os.environ.get("LAKE_DIR", "/home/claude/lake")
for d in ("silver", "quarentena", "controle"):
    os.makedirs(f"{LAKE}/{d}", exist_ok=True)

con = duckdb.connect()
con.execute("PRAGMA memory_limit='800MB'; PRAGMA threads=1;")

# ---------------------------------------------------------------- macros de limpeza
con.execute("""
CREATE MACRO money(x) AS try_cast(replace(replace(trim(x), '.', ''), ',', '.') AS DECIMAL(18,2));
CREATE MACRO ntxt(x)  AS CASE WHEN trim(x) IN ('', 'Sem informação', 'S/I') THEN NULL ELSE trim(x) END;
CREATE MACRO ncode(x) AS CASE WHEN trim(x) IN ('', 'Sem informação', 'S/I')
                               OR try_cast(trim(x) AS BIGINT) < 0 THEN NULL ELSE trim(x) END;
CREATE MACRO dte(x)   AS try_strptime(trim(x), '%d/%m/%Y')::DATE;
""")

UF_SIGLA = {"11":"RO","12":"AC","13":"AM","14":"RR","15":"PA","16":"AP","17":"TO","21":"MA","22":"PI",
            "23":"CE","24":"RN","25":"PB","26":"PE","27":"AL","28":"SE","29":"BA","31":"MG","32":"ES",
            "33":"RJ","35":"SP","41":"PR","42":"SC","43":"RS","50":"MS","51":"MT","52":"GO","53":"DF"}
con.execute("CREATE TABLE uf_map(cod2 VARCHAR, sigla VARCHAR)")
con.executemany("INSERT INTO uf_map VALUES (?,?)", list(UF_SIGLA.items()))

B = lambda t: f"read_parquet('{LAKE}/bronze/{t}.parquet')"
resultados = []   # relatório de regras


def processa(nome, stg_sql, regras, chave_dup=None):
    """
    stg_sql : SELECT com colunas já limpas (view de estágio)
    regras  : lista (id, severidade, descricao, condicao_de_VIOLAÇÃO)
    """
    if nome == "documento":
        # O nome do arquivo integra o hash. Cada grupo de ocorrências fica
        # inteiramente em um ano, inclusive quando dois CSV têm linhas iguais.
        origem = B("documentos")
        arquivos = con.execute(f"SELECT DISTINCT _arquivo_origem FROM {origem} ORDER BY 1").fetchall()
        consulta = stg_sql.replace(origem, f"(SELECT * FROM {origem} WHERE _arquivo_origem = ?)")
        for i, (arquivo,) in enumerate(arquivos):
            comando = "CREATE TEMP TABLE stg_documento AS " if i == 0 else "INSERT INTO stg_documento "
            con.execute(comando + consulta, [arquivo])
    else:
        con.execute(f"CREATE OR REPLACE TEMP TABLE stg_{nome} AS {stg_sql}")
    total = con.execute(f"SELECT count(*) FROM stg_{nome}").fetchone()[0]
    err, avs = [], []
    for rid, sev, desc, cond in regras:
        n = con.execute(f"SELECT count(*) FROM stg_{nome} WHERE coalesce(({cond}), false)").fetchone()[0]
        resultados.append(dict(tabela=nome, regra=rid, severidade=sev, descricao=desc,
                               violacoes=n, total=total, pct=round(100 * n / total, 3) if total else 0))
        (err if sev == "ERRO" else avs).append((rid, cond))
    exp_err = "list_filter([" + ",".join(f"CASE WHEN coalesce(({c}),false) THEN '{r}' END" for r, c in err) + "], lambda x: x IS NOT NULL)" if err else "[]::VARCHAR[]"
    exp_avs = "list_filter([" + ",".join(f"CASE WHEN coalesce(({c}),false) THEN '{r}' END" for r, c in avs) + "], lambda x: x IS NOT NULL)" if avs else "[]::VARCHAR[]"
    con.execute(f"""CREATE OR REPLACE TEMP TABLE chk_{nome} AS
                    SELECT *, {exp_err} AS _erros, array_to_string({exp_avs}, ',') AS _avisos FROM stg_{nome}""")
    con.execute(f"""COPY (SELECT * EXCLUDE (_erros) , array_to_string(_erros, ',') AS _erros
                          FROM chk_{nome} WHERE len(_erros) = 0)
                    TO '{LAKE}/silver/{nome}.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)""")
    con.execute(f"""COPY (SELECT * EXCLUDE (_erros), array_to_string(_erros, ',') AS _erros
                          FROM chk_{nome} WHERE len(_erros) > 0)
                    TO '{LAKE}/quarentena/{nome}.parquet' (FORMAT PARQUET, COMPRESSION ZSTD)""")
    ok = con.execute(f"SELECT count(*) FROM read_parquet('{LAKE}/silver/{nome}.parquet')").fetchone()[0]
    q = total - ok
    con.execute(f"DROP TABLE chk_{nome}")
    con.execute(f"DROP TABLE stg_{nome}")
    print(f"[silver] {nome:14s} entrada {total:>10,d} | silver {ok:>10,d} | quarentena {q:>6,d}")
    return dict(tabela=nome, entrada=total, silver=ok, quarentena=q)


resumo = []

# ================================================================ EMENDA (visão macro)
resumo.append(processa("emenda", f"""
SELECT
  md5(concat_ws('|', "Código da Emenda","Localidade de aplicação do recurso","Código Subfunção",
                "Código Ação","Código Plano Orçamentário","Ano da Emenda","Tipo de Emenda",
                "Código do Autor da Emenda", "Nome do Autor da Emenda")) AS emenda_sk,
  ncode("Código da Emenda")                         AS cod_emenda,
  try_cast("Ano da Emenda" AS INT)                  AS ano_emenda,
  trim("Tipo de Emenda")                            AS tipo_emenda,
  ncode("Código do Autor da Emenda")                AS cod_autor,
  ntxt("Nome do Autor da Emenda")                   AS autor,
  ntxt("Número da emenda")                          AS numero_emenda,
  ntxt("Possui Apoiador/Solicitante?")              AS possui_apoiador,
  ntxt("Localidade de aplicação do recurso")        AS localidade,
  ncode("Código Município IBGE")                    AS cod_municipio_ibge,
  ntxt("Município")                                 AS municipio,
  substr(ncode("Código UF IBGE"), 1, 2)             AS cod_uf,
  um.sigla                                          AS uf,
  ntxt("UF")                                        AS uf_nome,
  ntxt("Região")                                    AS regiao,
  ncode("Código Função")                            AS cod_funcao,
  ntxt("Nome Função")                               AS funcao,
  ncode("Código Subfunção")                         AS cod_subfuncao,
  ntxt("Nome Subfunção")                            AS subfuncao,
  ncode("Código Programa")                          AS cod_programa,
  ntxt("Nome Programa")                             AS programa,
  ncode("Código Ação")                              AS cod_acao,
  ntxt("Nome Ação")                                 AS acao,
  ncode("Código Plano Orçamentário")                AS cod_plano_orc,
  money("Valor Empenhado")                          AS vl_empenhado,
  money("Valor Liquidado")                          AS vl_liquidado,
  money("Valor Pago")                               AS vl_pago,
  money("Valor Restos A Pagar Inscritos")           AS vl_rap_inscritos,
  money("Valor Restos A Pagar Cancelados")          AS vl_rap_cancelados,
  money("Valor Restos A Pagar Pagos")               AS vl_rap_pagos,
  _arquivo_origem, _lote_id, _data_carga
FROM {B('emendas')} e
LEFT JOIN uf_map um ON um.cod2 = substr(e."Código UF IBGE", 1, 2)
""", [
    ("E01", "ERRO",  "Valor monetário não numérico", "vl_empenhado IS NULL OR vl_liquidado IS NULL OR vl_pago IS NULL"),
    ("E02", "ERRO",  "Valor monetário negativo (empenhado/liquidado/pago)", "vl_empenhado < 0 OR vl_liquidado < 0 OR vl_pago < 0"),
    ("E03", "ERRO",  "Ano da emenda fora de 2014–2026", "ano_emenda IS NULL OR ano_emenda NOT BETWEEN 2014 AND 2026"),
    ("E04", "AVISO", "Liquidado maior que empenhado", "vl_liquidado > vl_empenhado + 0.01"),
    ("E05", "AVISO", "Pago maior que liquidado", "vl_pago > vl_liquidado + 0.01"),
    ("E06", "AVISO", "Emenda sem código (não liga às demais bases)", "cod_emenda IS NULL"),
    ("E07", "AVISO", "Sem autor identificado", "autor IS NULL"),
    ("E08", "AVISO", "Sem município IBGE", "cod_municipio_ibge IS NULL"),
]))

# ================================================================ DOCUMENTO (transacional)
cols_doc = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM {B('documentos')}").fetchall()
            if not r[0].startswith("_")]
hash_doc = "md5(concat_ws('|', " + ",".join(f'"{c}"' for c in cols_doc) + "))"
resumo.append(processa("documento", f"""
SELECT * FROM (
  SELECT
    {hash_doc}                                       AS linha_hash,
    row_number() OVER (PARTITION BY {hash_doc})      AS ocorrencia,
    ncode("Código da Emenda")                        AS cod_emenda,
    try_cast("Ano da Emenda" AS INT)                 AS ano_emenda,
    ncode("Código do Autor da Emenda")               AS cod_autor,
    ntxt("Nome do Autor da Emenda")                  AS autor,
    trim("Tipo de Emenda")                           AS tipo_emenda,
    dte("Data Documento")                            AS data_documento,
    trim("Código Documento")                         AS cod_documento,
    trim("Fase da despesa")                          AS fase,
    money("Valor Empenhado")                         AS vl_empenhado,
    money("Valor Pago")                              AS vl_pago,
    CASE trim("Fase da despesa") WHEN 'Empenho'   THEN money("Valor Empenhado")
                                 WHEN 'Pagamento' THEN money("Valor Pago") END AS vl_fase,
    ntxt("Localidade de aplicação do recurso")       AS localidade,
    ncode("UF de aplicação do recurso")              AS uf_aplicacao,
    ncode("Código IBGE do município de aplicação do recurso") AS cod_municipio_aplicacao,
    ntxt("Município de aplicação do recurso")        AS municipio_aplicacao,
    ncode("Código favorecido")                       AS cod_favorecido,
    ntxt("Favorecido")                               AS favorecido,
    ntxt("Tipo Favorecido")                          AS tipo_favorecido,
    ntxt("UF Favorecido")                            AS uf_favorecido,
    ntxt("Município Favorecido")                     AS municipio_favorecido,
    ntxt("Órgão Superior")                           AS orgao_superior,
    ntxt("Órgão")                                    AS orgao,
    ntxt("UG")                                       AS ug,
    ntxt("Grupo Despesa")                            AS grupo_despesa,
    ntxt("Elemento Despesa")                         AS elemento_despesa,
    ntxt("Modalidade Aplicação Despesa")             AS modalidade,
    ncode("Código Função")                           AS cod_funcao,
    ntxt("Função")                                   AS funcao,
    ntxt("SubFunção")                                AS subfuncao,
    ntxt("Programa")                                 AS programa,
    ntxt("Ação")                                     AS acao,
    ntxt("Possui convênio?")                         AS possui_convenio,
    CAST(regexp_extract(_arquivo_origem, '^(\\d{{4}})', 1) AS INT) AS ano_arquivo,
    _arquivo_origem, _lote_id, _data_carga
  FROM {B('documentos')}
)
""", [
    ("D01", "ERRO",  "Data do documento inválida", "data_documento IS NULL"),
    ("D02", "ERRO",  "Fase da despesa fora de Empenho/Liquidação/Pagamento", "fase NOT IN ('Empenho','Liquidação','Pagamento')"),
    ("D03", "ERRO",  "Valor monetário não numérico", "vl_empenhado IS NULL OR vl_pago IS NULL"),
    ("D04", "AVISO", "Pagamento negativo (estorno/reversão)", "fase = 'Pagamento' AND vl_pago < 0"),
    ("D05", "AVISO", "Data fora do ano do arquivo", "year(data_documento) <> ano_arquivo"),
    ("D06", "AVISO", "Documento sem código de emenda", "cod_emenda IS NULL"),
    ("D07", "AVISO", "Favorecido sem código", "cod_favorecido IS NULL"),
    ("D08", "AVISO", "Linha idêntica repetida (provável item do mesmo documento; mantida)", "ocorrencia > 1"),
]))

# ================================================================ PARCERIA (prazo de execução)
resumo.append(processa("parceria", f"""
SELECT
  ncode("Emenda Parlamentar")            AS cod_emenda,
  ntxt("Autor da Emenda")                AS autor,
  trim("Código da Parceria")             AS cod_parceria,
  trim("Situação da Parceria")           AS situacao,
  ntxt("Ente Repassador")                AS ente_repassador,
  ntxt("Beneficiário (Ente Recebedor)")  AS beneficiario,
  ntxt("UF")                             AS uf,
  ntxt("Município")                      AS municipio,
  ntxt("Objeto")                         AS objeto,
  dte("Início Período Execução")         AS dt_inicio,
  dte("Fim Período Execução")            AS dt_fim,
  money("Valor (R$)")                    AS vl_parceria,
  _arquivo_origem, _lote_id, _data_carga
FROM {B('parcerias')}
""", [
    ("P01", "ERRO",  "Datas de execução inválidas", "dt_inicio IS NULL OR dt_fim IS NULL"),
    ("P02", "ERRO",  "Fim anterior ao início", "dt_fim < dt_inicio"),
    ("P03", "ERRO",  "Valor da parceria inválido ou não positivo", "vl_parceria IS NULL OR vl_parceria <= 0"),
    ("P04", "AVISO", "Parceria inativa", "situacao = 'Inativa'"),
    ("P05", "AVISO", "Sem código de emenda", "cod_emenda IS NULL"),
]))

# ================================================================ PLANO DE TRABALHO (transf. especiais)
resumo.append(processa("plano_te", f"""
SELECT
  ncode("Emenda Parlamentar")                   AS cod_emenda,
  ntxt("Autor da Emenda")                       AS autor,
  ntxt("Programa do Plano de Trabalho")         AS programa,
  trim("Situação do Plano de Trabalho")         AS situacao_plano,
  ntxt("CNPJ do Beneficiário")                  AS cnpj_beneficiario,
  ntxt("Beneficiário")                          AS beneficiario,
  ntxt("UF do Beneficiário")                    AS uf,
  ntxt("Plano de Ação")                         AS plano_acao,
  trim("Situação do Plano de Ação")             AS situacao_acao,
  ntxt("Detalhamento do Objeto")                AS objeto,
  money("Valor")                                AS vl_plano,
  _arquivo_origem, _lote_id, _data_carga
FROM {B('plano_transf_esp')}
""", [
    ("T01", "ERRO",  "Valor do plano inválido", "vl_plano IS NULL OR vl_plano < 0"),
    ("T02", "ERRO",  "Situação do plano ausente", "situacao_plano IS NULL"),
    ("T03", "AVISO", "Sem código de emenda", "cod_emenda IS NULL"),
]))

# ================================================================ CONVÊNIO
resumo.append(processa("convenio", f"""
SELECT
  ncode("Código da Emenda")          AS cod_emenda,
  ncode("Código Função")             AS cod_funcao,
  ntxt("Nome Função")                AS funcao,
  ntxt("Nome Subfunção")             AS subfuncao,
  ntxt("Localidade do gasto")        AS localidade,
  dte("Data Publicação Convênio")    AS dt_publicacao,
  ntxt("Convenente")                 AS convenente,
  ntxt("Objeto Convênio")            AS objeto,
  trim("Número Convênio")            AS num_convenio,
  money("Valor Convênio")            AS vl_convenio,
  _arquivo_origem, _lote_id, _data_carga
FROM {B('convenios')}
""", [
    ("C01", "ERRO",  "Data de publicação inválida", "dt_publicacao IS NULL"),
    ("C02", "ERRO",  "Valor do convênio inválido", "vl_convenio IS NULL OR vl_convenio < 0"),
    ("C03", "AVISO", "Sem código de emenda", "cod_emenda IS NULL"),
]))

# ================================================================ APOIAMENTO
resumo.append(processa("apoiamento", f"""
SELECT
  ncode("Código Apoiador")                           AS cod_apoiador,
  ntxt("Apoiador")                                   AS apoiador,
  try_cast("Data do Apoio" AS TIMESTAMP)             AS dt_apoio,
  try_cast(nullif(trim("Data Retirada do Apoio"), '') AS TIMESTAMP) AS dt_retirada_apoio,
  trim("Empenho")                                    AS empenho,
  ncode("Código da Emenda")                          AS cod_emenda,
  trim("Tipo de Emenda")                             AS tipo_emenda,
  try_cast("Ano da Emenda" AS INT)                   AS ano_emenda,
  ntxt("Nome do Autor da Emenda")                    AS autor,
  ntxt("Localidade de aplicação do recurso")         AS localidade,
  ntxt("Órgão Superior")                             AS orgao_superior,
  ntxt("Ação")                                       AS acao,
  money("Valor Empenhado")                           AS vl_empenhado,
  money("Valor Cancelado")                           AS vl_cancelado,
  money("Valor Pago")                                AS vl_pago,
  _arquivo_origem, _lote_id, _data_carga
FROM {B('apoiamento')}
""", [
    ("A01", "ERRO",  "Data do apoio inválida", "dt_apoio IS NULL"),
    ("A02", "ERRO",  "Valores monetários inválidos", "vl_empenhado IS NULL OR vl_pago IS NULL"),
    ("A03", "AVISO", "Apoio retirado", "dt_retirada_apoio IS NOT NULL"),
]))

# ---------------------------------------------------------------- integridade referencial (AVISOS)
con.execute(f"CREATE OR REPLACE TEMP VIEW s_emenda AS SELECT DISTINCT cod_emenda FROM read_parquet('{LAKE}/silver/emenda.parquet') WHERE cod_emenda IS NOT NULL")
for tab, col in [("documento", "cod_emenda"), ("parceria", "cod_emenda"), ("plano_te", "cod_emenda"),
                 ("convenio", "cod_emenda"), ("apoiamento", "cod_emenda")]:
    r = con.execute(f"""SELECT count(*), sum(CASE WHEN {col} IS NOT NULL AND {col} NOT IN (SELECT cod_emenda FROM s_emenda) THEN 1 ELSE 0 END)
                        FROM read_parquet('{LAKE}/silver/{tab}.parquet')""").fetchone()
    resultados.append(dict(tabela=tab, regra="REF", severidade="AVISO",
                           descricao="Código de emenda não encontrado na base macro",
                           violacoes=r[1] or 0, total=r[0], pct=round(100 * (r[1] or 0) / r[0], 3)))

import pandas as pd
rel = pd.DataFrame(resultados)
rel.to_csv(f"{LAKE}/controle/qualidade_regras.csv", index=False)
pd.DataFrame(resumo).to_csv(f"{LAKE}/controle/silver_resumo.csv", index=False)
print("\n--- regras com violação ---")
print(rel[rel.violacoes > 0].to_string(index=False))
