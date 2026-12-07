"""DAG manual do piloto. dag.test executa localmente as tarefas reais em sequência."""
from datetime import datetime, timezone
import json
import os
import hashlib
import argparse
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT = Path("/project")
silver = json.loads((PROJECT / "sql/fontes_silver.json").read_text())
gold = json.loads((PROJECT / "sql/ordem_gold.json").read_text())

def publicar_comprovante(context):
    registrar_execucao(context["dag_run"])


with DAG("emendas_lakehouse", schedule=None, start_date=datetime(2026,1,1,tzinfo=timezone.utc),
         on_success_callback=publicar_comprovante,
         catchup=False, max_active_runs=1, tags=["UNIVAG", "emendas"]) as dag:
    def task(name, args, script="job.py"):
        return BashOperator(task_id=name, bash_command=f"python /project/{script} {args}",
                            append_env=True, env={"PEI_RUN":"{{ run_id }}"})

    last = task("extrair_zips","extrair")
    for table in list(dict.fromkeys(list(silver.values()) + ["plano_parcerias","por_favorecido"])):
        op = task("bronze_" + table, "bronze " + table)
        last >> op
        last = op
    for table in silver:
        op = task("silver_" + table, "silver " + table)
        last >> op
        last = op
    gate = task("gate_qualidade","gate")
    last >> gate
    last = gate
    for table in gold:
        op = task("gold_" + table, "gold " + table)
        last >> op
        last = op
    last >> task("exportar_parquet","exportar") >> task("reconciliar_e_publicar","","validar.py")

def registrar_execucao(result):
    if result.state != "success":
        raise SystemExit("DAG encerrou com estado " + result.state)
    batch = hashlib.sha256(result.run_id.encode()).hexdigest()[:20]
    tasks = sorted(result.get_task_instances(), key=lambda task: task.end_date or result.end_date)
    evidence = {"dag": dag.dag_id, "run_id": result.run_id, "estado": result.state,
                "inicio": result.start_date, "fim": result.end_date,
                "tarefas": [{"nome": task.task_id, "estado": task.state,
                             "inicio": task.start_date, "fim": task.end_date}
                            for task in tasks]}
    target = Path("/output") / batch / "execucao_airflow.json"
    tmp = target.with_suffix(f".{os.getpid()}.tmp")
    tmp.write_text(json.dumps(evidence, ensure_ascii=False, indent=2, default=str))
    tmp.replace(target)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--comprovante", metavar="RUN_ID", help="Recupera o comprovante de uma execução existente")
    args = parser.parse_args()
    if args.comprovante:
        from airflow.models import DagRun
        from airflow.utils.session import create_session
        with create_session() as session:
            result = session.query(DagRun).filter_by(dag_id=dag.dag_id, run_id=args.comprovante).one()
            registrar_execucao(result)
    else:
        registrar_execucao(dag.test())
