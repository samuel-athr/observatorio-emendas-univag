"""Compara os arquivos que alimentarão o BI antes de liberar a publicação."""
from decimal import Decimal
import hashlib
from importlib.metadata import version
import json
import os
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from pathlib import Path

import duckdb

run_id = os.environ["PEI_RUN"]
batch = hashlib.sha256(run_id.encode()).hexdigest()[:20]
root = Path("/lake/lotes") / batch
output = Path("/output")
output.mkdir(exist_ok=True)
conn = duckdb.connect()
conn.execute("SET threads=1")
conn.execute("SET memory_limit='750MB'")
tables = json.loads(Path("/project/sql/ordem_gold.json").read_text()) + ["qualidade_regras"]
report = {"run_id": run_id, "lote": batch, "tabelas": {}, "metricas": {}, "delta": {}}
issues = []


def checksum(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


report["versoes"] = {pkg: version(pkg) for pkg in ("apache-airflow","pyspark","duckdb")}
report["versoes"]["delta_spark"] = "3.2.1"
report["origens_sha256"] = {p.name: checksum(p) for p in sorted(Path("/input").glob("*.zip"))}


def records(sql):
    cursor = conn.execute(sql)
    names = [col[0] for col in cursor.description]
    return [dict(zip(names,row)) for row in cursor.fetchall()]


def view(layer, table, folder):
    fn = "read_csv_auto" if table == "qualidade_regras" else "read_parquet"
    ext = "csv" if table == "qualidade_regras" else "parquet"
    name = f"{layer}_{table}"
    conn.execute(f"CREATE VIEW {name} AS SELECT * FROM {fn}('{folder}/{table}.{ext}')")
    return name


document_years = sorted(int(p.name[:4]) for p in (root / "raw").glob("*_EmendasParlamentares_PorDocumento.csv"))
report["anos_documentos"] = document_years
report["anos_apoiamento"] = sorted(int(p.name[:4]) for p in (root / "raw").glob("*_ApoiamentoEmendasParlamentares.csv"))
reference = Path("/reference")
historical = document_years != [2023, 2024, 2025, 2026] or report["anos_apoiamento"] != [2023, 2024, 2025, 2026]
if historical:
    # Reconstrução independente em DuckDB sobre os mesmos CSV, sem usar a saída Spark.
    temporary = TemporaryDirectory(dir=root)
    ref_lake = Path(temporary.name)
    env = dict(os.environ, LAKE_DIR=str(ref_lake), RAW_DIR=str(root / "raw"), RAW_ENCODING="utf-8")
    for script in ("01_bronze.py", "02_silver.py", "03_gold.py"):
        subprocess.run([sys.executable, str(Path("/project/referencia") / script)], env=env, check=True)
    reference = ref_lake / "gold"

for table in tables:
    actual = view("novo",table,root / "export")
    expected = view("bi",table,reference)
    a_cols = [x[0] for x in conn.execute(f"DESCRIBE {actual}").fetchall()]
    b_cols = [x[0] for x in conn.execute(f"DESCRIBE {expected}").fetchall()]
    if set(a_cols) != set(b_cols):
        raise ValueError(f"Colunas incompatíveis em {table}: {set(a_cols) ^ set(b_cols)}")
    # gerado_em é metadado técnico de execução e muda em cada lote.
    cols = ", ".join(c for c in b_cols if (table,c) != ("parametros","gerado_em"))
    def missing(left,right):
        if table == "fato_documento":
            # As partições cobrem a união das duas fontes, incluindo datas nulas.
            years = conn.execute(f"SELECT DISTINCT year(data_documento) FROM {left} UNION SELECT DISTINCT year(data_documento) FROM {right}").fetchall()
            total = 0
            for (year,) in years:
                where = "year(data_documento) IS NOT DISTINCT FROM ?"
                total += conn.execute(f"SELECT count(*) FROM (SELECT {cols} FROM {left} WHERE {where} EXCEPT ALL SELECT {cols} FROM {right} WHERE {where})", [year, year]).fetchone()[0]
            return total
        return conn.execute(f"SELECT count(*) FROM (SELECT {cols} FROM {left} EXCEPT ALL SELECT {cols} FROM {right})").fetchone()[0]
    plus, minus = missing(actual,expected), missing(expected,actual)
    report["tabelas"][table] = {"linhas":conn.execute(f"SELECT count(*) FROM {actual}").fetchone()[0],
                                "a_mais":plus,"a_menos":minus}
    if plus or minus:
        issues.append(f"{table}: +{plus} / -{minus}")

finance = """SELECT sum(vl_empenhado) AS empenhado, sum(vl_liquidado) AS liquidado,
    sum(vl_pago)+sum(vl_rap_pagos) AS pago_total, empenhado-pago_total AS saldo,
    round(100*pago_total/empenhado,2) AS execucao_pct, count(DISTINCT cod_emenda_key) AS emendas
    FROM novo_fato_execucao JOIN novo_dim_emenda USING (cod_emenda_key) WHERE ano_emenda BETWEEN {inicio} AND {fim}"""
report["metricas"]["financeiro"] = records(finance.format(inicio="(SELECT year(inicio_janela) FROM novo_parametros)", fim="(SELECT year(data_referencia) FROM novo_parametros)"))[0]
report["metricas"]["ciclo"] = records("""SELECT median(dias_emp_liq) FILTER (WHERE dias_emp_liq>=0) AS empenho_liquidacao,
    median(dias_liq_pag) FILTER (WHERE dias_liq_pag>=0) AS liquidacao_pagamento,
    median(dias_emp_pag) FILTER (WHERE dias_emp_pag>=0) AS empenho_pagamento
    FROM novo_fato_emenda_prazo WHERE coorte_valida""")[0]
report["metricas"]["p90_empenho_pagamento_dias"] = conn.execute("""
    SELECT quantile_cont(dias_emp_pag, 0.9) FROM novo_fato_emenda_prazo
    WHERE coorte_valida AND dias_emp_pag >= 0""").fetchone()[0]
report["metricas"]["planos_por_situacao"] = records("""
    SELECT resultado_acao, count(*) AS registros, sum(vl_plano) AS valor
    FROM novo_fato_plano_te GROUP BY resultado_acao ORDER BY resultado_acao""")
report["metricas"]["parcerias_com_prazo_vencido"] = records("""
    SELECT count(*) AS registros, sum(vl_parceria) AS valor
    FROM novo_fato_parceria WHERE prazo_vencido""")[0]
first_payment_sql = """WITH grupo_observado AS (
 SELECT meses, coorte, dt_primeiro_pagamento, dt_primeiro_empenho + CAST(30*meses AS INTEGER) AS marco
 FROM novo_fato_emenda_prazo CROSS JOIN (VALUES (1),(3),(6),(9),(12),(18),(24)) AS m(meses)
 CROSS JOIN novo_parametros
 WHERE coorte_valida AND vl_empenhado_docs>0 AND marco + 90 <= data_referencia
 AND (dt_primeiro_pagamento IS NULL OR dt_primeiro_pagamento > marco))
 SELECT {grupos}, count(*) AS elegiveis, count(*) FILTER (WHERE dt_primeiro_pagamento <= marco+90) AS receberam,
 round(100.0*receberam/elegiveis,2) AS taxa FROM grupo_observado GROUP BY {grupos} ORDER BY {grupos}"""
rows = records(first_payment_sql.format(grupos="meses"))
report["metricas"]["primeiro_pagamento_por_coorte"] = records(first_payment_sql.format(grupos="coorte, meses"))
report["metricas"]["primeiro_pagamento"] = rows
baseline = [(17052,9966),(8192,3811),(3825,1749),(1747,571),(1071,284),(604,108),(282,29)]
reference_rows = records(first_payment_sql.format(grupos="meses").replace("novo_fato_emenda_prazo", "bi_fato_emenda_prazo").replace("novo_parametros", "bi_parametros"))
if reference_rows != rows:
    issues.append("Contagens da previsão divergem da referência do período")
if not historical and [(r["elegiveis"],r["receberam"]) for r in rows] != baseline:
    issues.append("Contagens da previsão divergem do PBIX de referência")
fin = records(finance.format(inicio=2023, fim=2026))[0]
if [round(fin[k]/10**9,2) for k in ("empenhado","liquidado","pago_total","saldo")] != [
    Decimal(v) for v in ("168.88","114.00","137.19","31.69")]:
    issues.append("Totais divergem dos cartões do PBIX")
if str(fin["execucao_pct"]) != "81.23" or (not historical and list(report["metricas"]["ciclo"].values()) != [47,2,56]):
    issues.append("Execução percentual ou medianas divergentes")
if historical:
    temporary.cleanup()
for layer in ("bronze","silver","quarentena","gold"):
    report["delta"][layer] = {p.parent.parent.name:p.stem for p in sorted((root/layer).glob("*/_delta_log/[0-9]*.json"))}
report["data_referencia"] = conn.execute("SELECT data_referencia FROM novo_parametros").fetchone()[0]
report["controle_silver"] = {}
for metadata in sorted((root / "controle").glob("*_qualidade.json")):
    counts = json.loads(metadata.read_text())
    report["controle_silver"][metadata.stem.removesuffix("_qualidade")] = {
        "entrada": counts["total"], "aprovadas": counts["total"] - counts["quarentena"],
        "quarentena": counts["quarentena"],
    }
report["divergencias"] = issues
report["aprovado"] = not issues
evidence = output / ("reconciliacao-"+batch+".json")
evidence.write_text(json.dumps(report,ensure_ascii=False,indent=2,default=str))
if issues:
    raise ValueError(f"Falha na reconciliação: {issues}")
# Publicação por lote. Leitores só veem pastas completas.
target = output / batch
if target.exists():
    for source in (root / "export").iterdir():
        if checksum(source) != checksum(target / source.name):
            raise ValueError(f"O lote {batch} já foi publicado com outro conteúdo: {source.name}")
else:
    from tempfile import TemporaryDirectory
    with TemporaryDirectory(dir=output) as work:
        staging = Path(work) / batch
        shutil.copytree(root / "export",staging)
        shutil.copy(evidence,staging/"reconciliacao.json")
        staging.rename(target)
print(json.dumps(report,ensure_ascii=False,default=str))
