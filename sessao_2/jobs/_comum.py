# Databricks notebook source
# Parâmetros comuns das tarefas do Job (vêm dos parâmetros do Job) e import da biblioteca da sessão
import os, sys
for k, v in {"catalogo": "localiza", "schema": "engenharia", "volume": "landing", "kafka_modo": "simulado", "kafka_bootstrap": "",
             "kafka_topico": "localiza.telemetria", "kafka_secret_scope": "", "lakebase": "localiza-eng", "limite_quarentena_pct": "5", "origem_cadastros": "localiza.locacao"}.items():
    dbutils.widgets.text(k, v)
P = {k: dbutils.widgets.get(k).strip() for k in ["catalogo", "schema", "volume", "kafka_modo", "kafka_bootstrap", "kafka_topico", "kafka_secret_scope", "lakebase", "limite_quarentena_pct", "origem_cadastros"]}
CAT, SCH = P["catalogo"], P["schema"]
FQ = f"`{CAT}`.`{SCH}`"
LANDING = f"/Volumes/{CAT}/{SCH}/{P['volume']}"
_nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
sys.path.insert(0, "/Workspace" + os.path.dirname(os.path.dirname(_nb)) + "/lib")
import localiza_eng as le  # noqa: E402
from databricks.sdk import WorkspaceClient  # noqa: E402
w = WorkspaceClient()
le.carregar_cadastros(spark, P["origem_cadastros"])  # agências, grupos, clientes e frota da Sessão 1
