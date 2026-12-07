"""Executa uma etapa do lote dentro do contêiner do projeto."""
import hashlib
import io
import json
import os
import re
import shutil
import sys
import tempfile
import unicodedata
import zipfile
from pathlib import Path

import duckdb
from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

PROJECT = Path(__file__).parent
SQL = PROJECT / "sql"
RUN = hashlib.sha256(os.environ["PEI_RUN"].encode()).hexdigest()[:20]
ROOT = Path("/lake/lotes") / RUN
ROOT.mkdir(parents=True, exist_ok=True)
GOLD = json.loads((SQL / "ordem_gold.json").read_text())
SOURCES = json.loads((SQL / "fontes_silver.json").read_text())
RULES = json.loads((SQL / "regras.json").read_text())
PATTERNS = {
    "emendas": "EmendasParlamentares.csv",
    "convenios": "EmendasParlamentares_Convenios.csv",
    "parcerias": "EmendasParlamentares_Parcerias.csv",
    "plano_parcerias": "EmendasParlamentares_PlanodeTrabalhoParcerias.csv",
    "plano_transf_esp": "EmendasParlamentares_PlanodeTrabalhoTransferenciasEspeciais.csv",
    "por_favorecido": "EmendasParlamentares_PorFavorecido.csv",
    "documentos": "*_EmendasParlamentares_PorDocumento.csv",
    "apoiamento": "*_ApoiamentoEmendasParlamentares.csv",
}


def save_json(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str))
    temp.replace(path)


def extract():
    raw = ROOT / "raw"
    raw.mkdir(exist_ok=True)
    seen = set()
    for path in sorted(Path("/input").glob("*.zip")):
        with zipfile.ZipFile(path) as archive:
            for member in archive.infolist():
                name = Path(member.filename).name
                if not name.lower().endswith(".csv"):
                    continue
                if name in seen:
                    raise ValueError(f"Arquivo de origem repetido: {name}")
                seen.add(name)
                with archive.open(member) as binary, io.TextIOWrapper(binary, encoding="latin1", newline="") as source, (raw / name).open("w", encoding="utf8", newline="") as out:
                    shutil.copyfileobj(source, out, 1024 * 1024)
    for table, pattern in PATTERNS.items():
        files = sorted(raw.glob(pattern))
        if table in ("documentos", "apoiamento"):
            years = sorted(int(p.name[:4]) for p in files if re.fullmatch(r"[0-9]{4}", p.name[:4]))
            if len(years) != len(files) or not years or years != list(range(years[0], years[-1]+1)):
                raise ValueError(f"Janela de arquivos incompleta: {table}")
        elif len(files) != 1:
            raise ValueError(f"Fonte ausente ou ambígua: {pattern}")


def spark_session():
    return (SparkSession.builder.master("local[1]").appName("PEI-" + sys.argv[1])
            .config("spark.driver.memory", "512m")
            .config("spark.driver.extraJavaOptions", "-XX:ActiveProcessorCount=2 -XX:+UseSerialGC")
            .config("spark.sql.files.maxPartitionBytes", "24m")
            .config("spark.jars", "/opt/delta/delta.jar,/opt/delta/storage.jar")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.databricks.delta.snapshotPartitions", "2")
            .config("spark.sql.ui.retainedExecutions", "2")
            .config("spark.ui.enabled", "false").getOrCreate())


def read(layer, name):
    return spark.read.format("delta").load(str(ROOT / layer / name))


def write(frame, layer, name):
    frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(ROOT / layer / name))


def normalized(name):
    ascii_name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "_", ascii_name.lower()).strip("_")


def bronze(name):
    paths = sorted((ROOT / "raw").glob(PATTERNS[name]))
    # Preserve CSV field order, quoting, empty fields and source order for ties.
    with tempfile.TemporaryDirectory(dir=ROOT) as work, duckdb.connect() as con:
        con.execute("SET threads=1")
        con.execute("SET memory_limit='450MB'")
        frames = []
        for idx, path in enumerate(paths):
            tmp = Path(work) / f"{idx}.parquet"
            con.execute(f"""COPY (SELECT *, row_number() OVER () AS _ord
                FROM read_csv(?, delim=';', header=true, all_varchar=true, quote='"', escape='"'))
                TO '{tmp}' (FORMAT PARQUET)""", [str(path)])
            frame = spark.read.parquet(str(tmp))
            columns = [c for c in frame.columns if c != "_ord"]
            if idx == 0:
                original = columns
            if columns != original:
                # DuckDB's reference ingestion uses union_by_name across years.
                original = list(dict.fromkeys(original + columns))
            frames.append(frame.withColumn("_arquivo_origem", F.lit(path.name)))
        con.close()
        combined = frames[0]
        for frame in frames[1:]:
            combined = combined.unionByName(frame, allowMissingColumns=True)
        names = [normalized(c) if not c.startswith("_") else c for c in combined.columns]
        if len(names) != len(set(names)):
            raise ValueError(f"Colisão de nomes na Bronze: {name}")
        frame = combined.toDF(*names).withColumn("_lote_id", F.lit(RUN)).withColumn("_data_carga", F.current_timestamp())
        write(frame, "bronze", name)
        save_json(ROOT / "controle" / (name + "_colunas.json"), original)


def silver(name):
    source = SOURCES[name]
    cols = json.loads((ROOT / "controle" / (source + "_colunas.json")).read_text())
    raw = read("bronze", source).select(*[F.col(normalized(c)).alias(c.strip()) for c in cols],
                                        "_ord", "_arquivo_origem", "_lote_id", "_data_carga")
    if name == "documento":
        # The published model included DuckDB's filename column in linha_hash.
        # Reproduce that logical identifier regardless of the local mount point.
        legacy_filename = F.concat(F.lit("/home/claude/data/"), F.col("_arquivo_origem"))
        raw = raw.withColumn("_hash_origem", F.md5(F.concat_ws("|", *[F.col(c.strip()) for c in cols], legacy_filename)))
    raw.createOrReplaceTempView("bronze_" + source)
    if name == "emenda":
        spark.createDataFrame(list(json.loads((SQL / "uf.json").read_text()).items()), ["cod2","sigla"]).createOrReplaceTempView("uf_map")
    query = (SQL / "silver" / (name + ".sql")).read_text()
    macros = {
        "to_money": "try_cast(replace(replace(trim({0}), '.', ''), ',', '.') AS DECIMAL(18,2))",
        "ntxt": "CASE WHEN trim({0}) NOT IN ('','Sem informação','S/I') THEN trim({0}) END",
        "ncode": "CASE WHEN trim({0}) NOT IN ('','Sem informação','S/I') AND coalesce(try_cast(trim({0}) AS BIGINT),0)>=0 THEN trim({0}) END",
        "dte": "to_date(try_to_timestamp(trim({0}), 'dd/MM/yyyy'))",
    }
    for func, tpl in macros.items():
        query = re.sub(r"\b" + func + r"\((`[^`]+`)\)", lambda m: tpl.format(m[1]), query)
    frame = spark.sql(query)
    rules = RULES[name]
    for severity, col in [("ERRO","_erros"), ("AVISO","_avisos")]:
        frame = frame.withColumn(col, F.concat_ws(",", *[F.when(F.expr(cond), F.lit(rid)) for rid, sev, _, cond in rules if sev == severity]))
    frame.persist(StorageLevel.DISK_ONLY)
    try:
        counts = frame.agg(F.count("*").alias("total"), *[F.count(F.when(F.expr(cond),1)).alias(rid) for rid,_,_,cond in rules],
                           F.count(F.when(F.col("_erros") != "",1)).alias("quarentena")).first().asDict()
        write(frame.where("_erros = ''"), "silver", name)
        write(frame.where("_erros <> ''"), "quarentena", name)
        save_json(ROOT / "controle" / (name + "_qualidade.json"), counts)
    finally:
        frame.unpersist()


def gate():
    keys = read("silver", "emenda").select("cod_emenda").distinct()
    rows = []
    def record(name, rid, sev, desc, n, total):
        rows.append((name,rid,sev,desc,n,total,round(100*n/total,3) if total else 0.0))
    for name, rules in RULES.items():
        counts = json.loads((ROOT / "controle" / (name + "_qualidade.json")).read_text())
        n, q = counts["total"], counts["quarentena"]
        if not n or q / n > .01:
            raise ValueError(f"Gate de qualidade: {name} ({q}/{n})")
        for rid, sev, desc, _ in rules:
            record(name,rid,sev,desc,counts[rid],n)
        if name != "emenda":
            missing = read("silver",name).where("cod_emenda IS NOT NULL").join(keys,"cod_emenda","left_anti").count()
            record(name,"REF","AVISO","Código de emenda não encontrado na base macro",missing,n-q)
    write(spark.createDataFrame(rows,["tabela","regra","severidade","descricao","violacoes","total","pct"]), "gold","qualidade_regras")


def gold(name):
    query = (SQL / "gold" / (name+".sql")).read_text()
    for layer, table in set(re.findall(r"\b(silver|gold)_(\w+)", query)):
        read(layer,table).createOrReplaceTempView(layer+"_"+table)
    write(spark.sql(query), "gold", name)


def export():
    folder = ROOT / "export"
    folder.mkdir(exist_ok=True)
    for name in GOLD + ["qualidade_regras"]:
        df = read("gold", name).coalesce(1)
        with tempfile.TemporaryDirectory(dir=ROOT) as tmp:
            if name == "qualidade_regras":
                df.write.mode("overwrite").option("header","true").csv(tmp)
                suffix = "csv"
            else:
                df.write.mode("overwrite").option("compression","snappy").parquet(tmp)
                suffix = "parquet"
            single, = Path(tmp).glob("part-*."+suffix)
            single.replace(folder / (name+"."+suffix))


if __name__ == "__main__":
    stage = sys.argv[1]
    if stage == "extrair":
        extract()
    else:
        spark = spark_session()
        spark.sparkContext.setLogLevel("ERROR")
        try:
            {"bronze":bronze,"silver":silver,"gate":gate,"gold":gold,"exportar":export}[stage](*sys.argv[2:])
        finally:
            spark.stop()
