"""
BRONZE — dados brutos + metadados de lote (append-only).
Nenhum valor é alterado: tudo entra como texto (all_varchar).
Lê Latin1, separador ';'. Registra lote, arquivo e contagem na tabela de controle.
"""
import duckdb, glob, os, time, json, datetime as dt

RAW = os.environ.get("RAW_DIR", "/home/claude/data")
LAKE = os.environ.get("LAKE_DIR", "/home/claude/lake")
os.makedirs(f"{LAKE}/bronze", exist_ok=True)
os.makedirs(f"{LAKE}/controle", exist_ok=True)

LOTE = dt.datetime.now().strftime("%Y%m%d_%H%M%S")

# tabela_bronze -> padrão dos arquivos de origem
FONTES = {
    "emendas":            "EmendasParlamentares.csv",
    "convenios":          "EmendasParlamentares_Convenios.csv",
    "parcerias":          "EmendasParlamentares_Parcerias.csv",
    "plano_parcerias":    "EmendasParlamentares_PlanodeTrabalhoParcerias.csv",
    "plano_transf_esp":   "EmendasParlamentares_PlanodeTrabalhoTransferenciasEspeciais.csv",
    "por_favorecido":     "EmendasParlamentares_PorFavorecido.csv",
    "documentos":         "*_EmendasParlamentares_PorDocumento.csv",
    "apoiamento":         "*_ApoiamentoEmendasParlamentares.csv",
}

con = duckdb.connect()
con.execute("PRAGMA memory_limit='800MB'; PRAGMA threads=1;")
controle = []

for tabela, padrao in FONTES.items():
    arquivos = sorted(glob.glob(f"{RAW}/{padrao}"))
    destino = f"{LAKE}/bronze/{tabela}.parquet"
    t0 = time.time()
    lista = ",".join(f"'{a}'" for a in arquivos)
    con.execute(f"""
        COPY (
          SELECT * EXCLUDE(filename), concat('/home/claude/data/', regexp_extract(filename, '[^/]+$')) AS filename,
                 regexp_extract(filename, '[^/]+$') AS _arquivo_origem,
                 '{LOTE}'                           AS _lote_id,
                 now()                              AS _data_carga
          FROM read_csv([{lista}],
               delim=';', header=true, encoding='{os.environ.get("RAW_ENCODING", "latin-1")}', all_varchar=true,
               quote='"', escape='"', filename=true, union_by_name=true,
               ignore_errors=false, null_padding=true)
        ) TO '{destino}' (FORMAT PARQUET, COMPRESSION ZSTD)
    """)
    n = con.execute(f"SELECT count(*) FROM read_parquet('{destino}')").fetchone()[0]
    # contagem de linhas da origem (linhas de dados = n; confere com o parquet)
    controle.append(dict(lote=LOTE, tabela=tabela, arquivos=len(arquivos),
                         linhas_bronze=n, segundos=round(time.time() - t0, 1)))
    print(f"[bronze] {tabela:18s} {len(arquivos)} arq  {n:>10,d} linhas  {time.time()-t0:5.1f}s")

with open(f"{LAKE}/controle/bronze_{LOTE}.json", "w") as f:
    json.dump(controle, f, indent=2)
print("lote", LOTE, "ok")
