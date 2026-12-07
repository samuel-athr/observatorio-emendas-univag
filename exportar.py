"""Gera os agregados do painel a partir do último lote aprovado. Requer duckdb."""
import csv
import json
import sys
from datetime import datetime
from pathlib import Path

import duckdb

root = Path(sys.argv[1])
dest = Path(__file__).parent / "docs" / "dados.js"
candidates = []
for proof in root.glob("*/execucao_airflow.json"):
    run = json.loads(proof.read_text("utf-8"))
    report = json.loads(proof.with_name("reconciliacao.json").read_text("utf-8"))
    if run["estado"] == "success" and report["aprovado"] and run["run_id"] == report["run_id"] and proof.parent.name == report["lote"]:
        candidates.append((datetime.fromisoformat(run["fim"]), proof.parent, report))
_, path, report = max(candidates, key=lambda item: item[0])
db = duckdb.connect()
for p in path.glob("*.parquet"):
    db.read_parquet(str(p)).create_view(p.stem)

def rows(query):
    return [list(row) for row in db.execute(query).fetchall()]

years = report["anos_documentos"]
db.execute(f"""create view fin as select f.*,d.ano_emenda,d.tipo_curto,d.autor,u.regiao
    from fato_execucao f join dim_emenda d using(cod_emenda_key) left join dim_uf u using(uf)
    where ano_emenda between {min(years)} and {max(years)}""")
data = dict(lote=report["lote"], referencia=report["data_referencia"], anos=years,
            metricas=report["metricas"], silver=report["controle_silver"])
finance = "sum(vl_empenhado),sum(vl_pago)+sum(vl_rap_pagos),sum(vl_liquidado),count(distinct cod_emenda_key)"
data["recortes"] = rows("""select ano_emenda, uf, tipo_curto, funcao, sum(vl_empenhado),
    coalesce(sum(vl_pago),0)+coalesce(sum(vl_rap_pagos),0),sum(vl_liquidado)
    from fin group by all order by 1,2,3,4""")
data["contagens"] = rows("""select ano_emenda, uf,tipo_curto,count(distinct cod_emenda_key)
    from fin group by cube(ano_emenda,uf,tipo_curto)""")
data["financeiro"] = {}
for field in ("ano_emenda", "uf", "funcao", "tipo_curto", "regiao", "autor"):
    data["financeiro"][field] = rows(f"select ano_emenda,{field},{finance} from fin group by 1,2 order by 1,3 desc")
data["ciclo"] = rows("""select coorte, median(dias_emp_liq) filter(where dias_emp_liq>=0),
    median(dias_liq_pag) filter(where dias_liq_pag>=0), median(dias_emp_pag) filter(where dias_emp_pag>=0)
    from fato_emenda_prazo where coorte_valida group by 1 order by 1""")
for key, table, dim, measure, cond in [
    ("status","fato_emenda_prazo","status_execucao","count(*)","true"),
    ("espera","fato_emenda_prazo","faixa_aging","count(*)","faixa_aging is not null"),
    ("acao","fato_plano_te","resultado_acao","count(*),sum(vl_plano)","true"),
    ("planos","fato_plano_te","situacao_plano","count(*)","true"),
    ("impedidos","fato_plano_te","uf","sum(vl_plano)","resultado_acao='Impedido'"),
    ("prazos","fato_parceria","faixa_prazo","count(*),sum(vl_parceria)","true"),
    ("vencidos","fato_parceria","situacao","count(*)","prazo_vencido"),
    ("ufVencidos","fato_parceria","uf","sum(vl_parceria)","prazo_vencido")]:
    data[key] = rows(f"select {dim},{measure} from {table} where {cond} group by 1 order by 2 desc")
data["curva"] = rows("select coorte, periodo_30d,pct_pago_acum from coorte_curva order by 1,2")
with (path/"qualidade_regras.csv").open(encoding="utf-8-sig") as f:
    data["regras"] = list(csv.DictReader(f))
annual = data["financeiro"]["ano_emenda"]
for idx, key in [(2,"empenhado"), (3,"pago_total"), (4,"liquidado"), (5,"emendas")]:
    assert abs(float(sum(r[idx] for r in annual))-float(report["metricas"]["financeiro"][key])) < 0.01
for result in data["metricas"]["primeiro_pagamento"]:
    parts = [r for r in data["metricas"]["primeiro_pagamento_por_coorte"] if r["meses"] == result["meses"]]
    assert all(sum(r[k] for r in parts)==result[k] for k in ("elegiveis","receberam"))
dest.write_text("const gold="+json.dumps(data, default=float, ensure_ascii=False, separators=(",",":")).replace("<","\\u003c")+";",encoding="utf-8")
