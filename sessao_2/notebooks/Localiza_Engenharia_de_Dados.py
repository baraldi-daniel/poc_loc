# Databricks notebook source
# MAGIC %md
# MAGIC # Localiza · Engenharia de dados de ponta a ponta
# MAGIC **Apps da Sessão 1 → fontes → ingestão do S3 → Jobs → pipeline declarativo → qualidade → DQX → monitoramento → consumo → dbt → Kafka → Real-Time Mode → Zerobus**
# MAGIC
# MAGIC | Parte | O que faz | Onde aparece |
# MAGIC |---|---|---|
# MAGIC | 1 | **Apps da Sessão 1** publicados de novo, com outros nomes e tamanho **Large**: *Pergunte aos dados* (Genie One via MCP) e o MCP *Detetive de Carros* | Compute → Apps |
# MAGIC | 2 | **Fontes**: reservas (JSON), devoluções (CSV) e CDC do CRM de clientes, em cima dos **cadastros da Sessão 1** | S3 · Catalog → Volumes |
# MAGIC | 3 | **Ingestão de arquivos do S3 com Auto Loader**: como subir os arquivos, `read_files`, `COPY INTO` e Auto Loader com **evolução de schema** | Notebook |
# MAGIC | 4 | **Jobs e orquestração (sem declarativo)**: Job com notebooks — Auto Loader, transformação em PySpark e **CDC com MERGE** — com dependências, condição, retries, gatilho por arquivo | Jobs & Pipelines |
# MAGIC | 5 | **Pipeline declarativo (Lakeflow)**: o mesmo fluxo em bronze → silver → gold, com **AUTO CDC** (SCD 2) — e a comparação com o MERGE da Parte 4 | Jobs & Pipelines |
# MAGIC | 6 | **Qualidade no pipeline**: métricas das expectations | Jobs & Pipelines |
# MAGIC | 7 | **DQX**: regras sem IA (quarentena), profiler e **DQX com GenAI**; Job de orquestração: notebook → pipeline → DQX → condição → alerta | Catalog · Jobs |
# MAGIC | 8 | **Monitoramento de qualidade**: Lakehouse Monitoring (perfil e drift) + detecção de anomalias | Catalog → Quality |
# MAGIC | 9 | **Consumo**: system tables — execuções, custos (DBUs e US$), consultas, linhagem e auditoria | SQL / Notebook |
# MAGIC | 10 | **dbt** (à parte): staging → marts, incremental, testes, documentação no UC, como tarefa dbt serverless | Jobs & Pipelines |
# MAGIC | 11 | **Kafka**: telemetria dos carros — leitura do tópico, janela de tempo e entrada no pipeline declarativo | Notebook · Pipeline |
# MAGIC | 12 | **Spark Real-Time Mode → Lakebase**: alerta de velocidade gravado no Postgres em milissegundos | Jobs · Lakebase |
# MAGIC | 13 | **Zerobus**: eventos do app do cliente gravados direto em Delta, sem broker | Catalog |
# MAGIC
# MAGIC **Como usar:** ajuste os parâmetros e clique em **Run all**. O widget **00** decide se as partes finais (10 a 13) rodam no Run all.
# MAGIC Pode rodar de novo: nada é duplicado. Todos os dados são **fictícios**; os cadastros vêm da Sessão 1 (`localiza.locacao`).

# COMMAND ----------

# MAGIC %md ## Parte 0 · Parâmetros

# COMMAND ----------

# MAGIC %pip install -q "databricks-labs-dqx[llm]>=0.17" "psycopg[binary]>=3.1" "databricks-sdk>=0.81" databricks-zerobus-ingest-sdk
# MAGIC %restart_python

# COMMAND ----------

dbutils.widgets.dropdown("partes_finais", "sim", ["sim", "nao"], "00. Rodar partes 10 a 13 (dbt, Kafka, Real-Time Mode, Zerobus)")
dbutils.widgets.text("catalogo", "localiza", "01. Catálogo")
dbutils.widgets.text("schema", "engenharia", "02. Schema")
dbutils.widgets.text("landing_s3", "s3://baraldibucketext/localiza_landing", "03. Landing no S3")
dbutils.widgets.text("origem_cadastros", "localiza.locacao", "04. Sessão 1 (catálogo.schema)")
dbutils.widgets.text("dominio", "Localiza", "05. Domínio da Sessão 1")
dbutils.widgets.text("app_nome", "localiza-pergunte-dados", "06. App da Sessão 1 (novo nome)")
dbutils.widgets.text("mcp_nome", "mcp-localiza-detetive", "07. MCP da Sessão 1 (novo nome)")
dbutils.widgets.dropdown("kafka_modo", "simulado", ["simulado", "kafka"], "08. Kafka")
dbutils.widgets.text("kafka_bootstrap", "", "09. Kafka bootstrap (modo kafka)")
dbutils.widgets.text("kafka_topico", "localiza.telemetria", "10. Tópico")
dbutils.widgets.text("kafka_secret_scope", "", "11. Secret scope Kafka (usuario/senha)")
dbutils.widgets.text("lakebase", "localiza-eng", "12. Projeto Lakebase (destino do RTM)")
dbutils.widgets.text("rtm_minutos", "3", "13. Real-Time Mode: minutos (0 = pular)")
dbutils.widgets.text("warehouse_id", "", "14. SQL warehouse (vazio = automático)")
dbutils.widgets.text("limite_quarentena_pct", "5", "15. Limite de quarentena (%)")
dbutils.widgets.text("email_alertas", "", "16. E-mail dos alertas (vazio = você)")
dbutils.widgets.dropdown("rodar_jobs", "sim", ["sim", "nao"], "17. Rodar os Jobs ao criar")
dbutils.widgets.text("modelo_dqx", "databricks-claude-sonnet-4-6", "18. Modelo do DQX com IA")
dbutils.widgets.dropdown("recomecar", "nao", ["nao", "sim"], "19. Recomeçar do zero (apaga dados e a landing)")
dbutils.widgets.text("local_armazenamento", "", "20. Managed location (se o catálogo não existir)")

g = lambda k: dbutils.widgets.get(k).strip()  # noqa: E731
PARTES_FINAIS = g("partes_finais") == "sim"
CAT, SCH = g("catalogo"), g("schema")
SCH_MARTS = f"{SCH}_marts"
LANDING_S3 = g("landing_s3").rstrip("/")
ORIGEM, DOM = g("origem_cadastros"), g("dominio")
APP_NOME, MCP_NOME = g("app_nome"), g("mcp_nome")
KAFKA_MODO, KAFKA_BOOT, TOPICO, KAFKA_SCOPE = g("kafka_modo"), g("kafka_bootstrap"), g("kafka_topico"), g("kafka_secret_scope")
LB_PROJ, RTM_MIN = g("lakebase"), float(g("rtm_minutos") or 0)
WH, LIMITE, RODAR_JOBS = g("warehouse_id"), float(g("limite_quarentena_pct") or 5), g("rodar_jobs") == "sim"
MODELO_DQX = g("modelo_dqx")  # o DQX usa temperature=0: escolha um modelo que aceite o parâmetro
RECOMECAR, LOCAL = g("recomecar") == "sim", g("local_armazenamento")
VOL = "landing"
FQ, FQM = f"`{CAT}`.`{SCH}`", f"`{CAT}`.`{SCH_MARTS}`"
LANDING = f"/Volumes/{CAT}/{SCH}/{VOL}"          # volume externo = a pasta landing no S3
PIPELINE_NOME = f"localiza · medalhão ({CAT}.{SCH})"
JOB_NB_NOME = f"localiza · ETL com notebooks ({CAT}.{SCH})"
JOB_NOME = f"localiza · orquestração ({CAT}.{SCH})"
TAGS = {"projeto": "localiza-poc", "sessao": "2-engenharia"}

import json, os, re, sys, time
import pandas as pd
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError

w = WorkspaceClient()
HOST = w.config.host.rstrip("/")
WS_ID = w.get_workspace_id()
EU = w.current_user.me().user_name
EMAIL = g("email_alertas") or EU
NB = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
RAIZ = "/Workspace" + os.path.dirname(os.path.dirname(NB))  # pasta sessao_2
REPO = os.path.dirname(RAIZ)                                 # raiz do repositório (tem sessao_1 ao lado)
sys.path.insert(0, f"{RAIZ}/lib")
import localiza_eng as le  # noqa: E402

q = spark.sql


def api(method, path, body=None, query=None, ok_erros=()):
    try:
        return w.api_client.do(method, path, body=body, query=query) or {}
    except DatabricksError as e:
        msg = f"{getattr(e, 'error_code', '')} {type(e).__name__} {e}".lower()
        if any(k.lower() in msg for k in ok_erros) or ("not_found" in [k.lower() for k in ok_erros] and ("notfound" in msg or "not found" in msg)):
            return None
        raise


def link(caminho, texto):
    sep = "&" if "?" in caminho else "?"
    return f'<a href="{HOST}{caminho}{sep}o={WS_ID}" target="_blank">{texto}</a>'


def rodar_job(job_id, limite=3600):
    run_id = api("POST", "/api/2.2/jobs/run-now", body={"job_id": job_id})["run_id"]
    t0 = time.time()
    while time.time() - t0 < limite:
        r = api("GET", "/api/2.2/jobs/runs/get", query={"run_id": run_id})
        if r["state"]["life_cycle_state"] in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED"):
            break
        time.sleep(15)
    print("execução", run_id, "→", r["state"].get("result_state"), f"em {int(time.time() - t0)} s")
    display(pd.DataFrame([{"tarefa": t["task_key"], "resultado": t["state"].get("result_state") or t["state"].get("life_cycle_state"),
                           "tentativa": t.get("attempt_number", 0), "segundos": round((t.get("execution_duration") or 0) / 1000)} for t in r["tasks"]]))
    displayHTML(link(f"/jobs/{job_id}/runs/{run_id}", "Ver a execução ↗"))
    return r


if not WH:
    _whs = list(w.warehouses.list())
    WH = next((x.id for x in _whs if str(x.state).endswith("RUNNING")), _whs[0].id)
for pasta in ("pipeline", "dbt_localiza", "jobs", "lib", "landing_exemplo"):
    assert os.path.isdir(f"{RAIZ}/{pasta}"), f"Não achei {RAIZ}/{pasta}: rode este notebook de dentro da pasta sessao_2 do repositório."
print(f"destino={CAT}.{SCH} · landing={LANDING_S3} · Sessão 1={ORIGEM} · warehouse={WH}")


PARAMS = {"catalogo": CAT, "schema": SCH, "volume": VOL, "kafka_modo": KAFKA_MODO, "kafka_bootstrap": KAFKA_BOOT, "kafka_topico": TOPICO,
          "kafka_secret_scope": KAFKA_SCOPE, "lakebase": LB_PROJ, "limite_quarentena_pct": str(LIMITE), "origem_cadastros": ORIGEM}


def nb(chave, caminho, depende=(), **extra):
    t = {"task_key": chave, "notebook_task": {"notebook_path": f"{RAIZ}/jobs/{caminho}", "source": "WORKSPACE",
                                              "base_parameters": {k: f"{{{{job.parameters.{k}}}}}" for k in PARAMS}},
         "depends_on": [d if isinstance(d, dict) else {"task_key": d} for d in depende], "max_retries": 1, "min_retry_interval_millis": 10000}
    t.update(extra)
    return t


def criar_job(nome, tarefas, descricao, extra=None):
    spec = {"name": nome, "tags": TAGS, "max_concurrent_runs": 1, "queue": {"enabled": True}, "timeout_seconds": 5400,
            "parameters": [{"name": k, "default": v} for k, v in PARAMS.items()], "tasks": tarefas, "description": descricao,
            "trigger": {"pause_status": "PAUSED", "file_arrival": {"url": f"{LANDING}/reservas/", "min_time_between_triggers_seconds": 600}},
            "email_notifications": {"on_failure": [EMAIL], "on_duration_warning_threshold_exceeded": [EMAIL]},
            "health": {"rules": [{"metric": "RUN_DURATION_SECONDS", "op": "GREATER_THAN", "value": 2400}]}, **(extra or {})}
    jid = next((j.job_id for j in w.jobs.list(name=nome)), None)
    if jid:
        api("POST", "/api/2.2/jobs/reset", body={"job_id": jid, "new_settings": spec})
    else:
        jid = api("POST", "/api/2.2/jobs/create", body=spec)["job_id"]
    print("job:", nome, jid)
    displayHTML(link(f"/jobs/{jid}", f"Abrir o Job {nome} ↗"))
    return jid


def rodar_pipeline(pid, full_refresh=False, limite=1800):
    upd = None
    for _ in range(30):
        try:
            upd = api("POST", f"/api/2.0/pipelines/{pid}/updates", body={"full_refresh": full_refresh})["update_id"]
            break
        except DatabricksError as e:
            if "active update" not in str(e).lower() and "already running" not in str(e).lower():
                raise
            time.sleep(20)
    t0, estado = time.time(), None
    while time.time() - t0 < limite:
        estado = api("GET", f"/api/2.0/pipelines/{pid}/updates/{upd}")["update"]["state"]
        if estado in ("COMPLETED", "FAILED", "CANCELED"):
            break
        time.sleep(15)
    print(f"update {upd}: {estado} em {int(time.time() - t0)} s")
    if estado != "COMPLETED":
        erros = [e for e in api("GET", f"/api/2.0/pipelines/{pid}/events", query={"max_results": 50, "filter": "level='ERROR'"}).get("events", [])]
        for ev in erros[:3]:
            print("  ✗", (ev.get("message") or "")[:300], "|", json.dumps(ev.get("error", {}).get("exceptions", [{}])[0].get("message", ""))[:400])
        raise RuntimeError(f"pipeline terminou em {estado}")
    return upd


# retomar no meio (depois de reiniciar o Python): ids do pipeline e dos Jobs, se já existirem
PIPELINE_ID = next((p_.pipeline_id for p_ in w.pipelines.list_pipelines(filter=f"name LIKE '{PIPELINE_NOME}'") if p_.name == PIPELINE_NOME), None)
JOB_NB_ID = next((j.job_id for j in w.jobs.list(name=JOB_NB_NOME)), None)
JOB_ID = next((j.job_id for j in w.jobs.list(name=JOB_NOME)), None)
APP_URL = (api("GET", f"/api/2.0/apps/{APP_NOME}", ok_erros=("NOT_FOUND", "does not exist")) or {}).get("url") if APP_NOME else None
MCP_URL = (api("GET", f"/api/2.0/apps/{MCP_NOME}", ok_erros=("NOT_FOUND", "does not exist")) or {}).get("url") if MCP_NOME else None
RESUMO_DQX = {"pct_quarentena": "—"}

# COMMAND ----------

# Recomeçar do zero (opcional): apaga o que esta sessão criou — Jobs, pipeline, monitores, Real-Time Mode no Postgres,
# os schemas da sessão e os arquivos da landing no S3. Os apps e o projeto Lakebase continuam (são reaproveitados).
if RECOMECAR:
    print("recomeçando do zero…")
    for nome in (JOB_NOME, JOB_NB_NOME):
        for j in list(w.jobs.list(name=nome)):
            w.jobs.delete(j.job_id); print("  job apagado:", nome)
    for p_ in [p for p in w.pipelines.list_pipelines(filter=f"name LIKE '{PIPELINE_NOME}'") if p.name == PIPELINE_NOME]:
        w.pipelines.delete(p_.pipeline_id)
        for _ in range(60):
            if not api("GET", f"/api/2.0/pipelines/{p_.pipeline_id}", ok_erros=("NOT_FOUND", "does not exist")):
                break
            time.sleep(5)
        print("  pipeline apagado")
    for tipo, nome in (("table", f"{CAT}.{SCH}.reservas_validadas"), ("schema", f"{CAT}.{SCH}"), ("table", f"{CAT}.{SCH_MARTS}.fct_locacoes"), ("schema", f"{CAT}.{SCH_MARTS}")):
        try:
            oid = w.tables.get(nome).table_id if tipo == "table" else w.schemas.get(nome).schema_id
            api("DELETE", f"/api/data-quality/v1/monitors/{tipo}/{oid}", ok_erros=("NOT_FOUND", "does not exist", "cannot find"))
        except DatabricksError:
            pass
    # restos de versões anteriores desta sessão (oficina no Lakebase e synced table)
    api("DELETE", f"/api/2.0/postgres/synced_tables/{CAT}.{SCH_MARTS}.frota_online", ok_erros=("NOT_FOUND", "does not exist"))
    if LB_PROJ and api("GET", f"/api/2.0/postgres/projects/{LB_PROJ}", ok_erros=("NOT_FOUND", "does not exist")):
        db = f"projects/{LB_PROJ}/branches/production/databases/databricks-postgres"
        api("DELETE", f"/api/2.0/postgres/{db}/cdf-configs/" + re.sub(r"[^a-z0-9_]", "_", f"oficina_{SCH}".lower())[:63], ok_erros=("NOT_FOUND", "does not exist"))
        with le.conectar_lakebase(w, LB_PROJ, EU) as conn:
            conn.execute(f'DROP SCHEMA IF EXISTS tempo_real CASCADE; DROP SCHEMA IF EXISTS oficina CASCADE; DROP SCHEMA IF EXISTS "{SCH_MARTS}" CASCADE;')
    q(f"DROP SCHEMA IF EXISTS {FQM} CASCADE")
    q(f"DROP SCHEMA IF EXISTS {FQ} CASCADE")
    try:
        dbutils.fs.rm(LANDING_S3, True); print("  landing no S3 limpa:", LANDING_S3)
    except Exception as e:  # noqa: BLE001
        print("  landing:", str(e)[:120])
    print("pronto: a próxima etapa recria tudo a partir do lote 1")

# COMMAND ----------

if CAT not in [c.name for c in w.catalogs.list()]:
    try:
        q(f"CREATE CATALOG IF NOT EXISTS `{CAT}`" + (f" MANAGED LOCATION '{LOCAL}'" if LOCAL else ""))
    except Exception as e:
        if LOCAL:
            raise
        loc = next(iter(w.external_locations.list()), None)
        assert loc, f"Não consegui criar o catálogo {CAT}: informe 'local_armazenamento'. Erro: {str(e)[:200]}"
        LOCAL = loc.url.rstrip("/") + f"/{CAT}"
        q(f"CREATE CATALOG IF NOT EXISTS `{CAT}` MANAGED LOCATION '{LOCAL}'")
q(f"CREATE SCHEMA IF NOT EXISTS {FQ} COMMENT 'Localiza · engenharia de dados: landing, bronze, silver e gold (dados fictícios).'")
q(f"CREATE SCHEMA IF NOT EXISTS {FQM} COMMENT 'Localiza · marts publicados pelo dbt (dados fictícios).'")
vol = api("GET", f"/api/2.1/unity-catalog/volumes/{CAT}.{SCH}.{VOL}", ok_erros=("NOT_FOUND", "does not exist"))
if vol and vol.get("volume_type") != "EXTERNAL":
    raise RuntimeError(f"O volume {CAT}.{SCH}.{VOL} já existe e não aponta para o S3. Rode com recomecar = sim.")
q(f"CREATE EXTERNAL VOLUME IF NOT EXISTS {FQ}.`{VOL}` LOCATION '{LANDING_S3}' COMMENT 'Landing no S3: arquivos que chegam dos sistemas de origem.'")
q(f"CREATE VOLUME IF NOT EXISTS {FQ}.checkpoints COMMENT 'Checkpoints do Auto Loader nos Jobs com notebooks.'")
for sub in ("reservas", "devolucoes", "clientes_cdc", "referencia"):
    dbutils.fs.mkdirs(f"{LANDING}/{sub}")
print("ok:", CAT, SCH, SCH_MARTS, "· landing", LANDING, "=", LANDING_S3)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 1 · Apps da Sessão 1 (com outros nomes, tamanho Large)
# MAGIC Os dois apps da Sessão 1 são publicados de novo a partir das pastas `sessao_1/app` e `sessao_1/mcp` do repositório,
# MAGIC sobre os mesmos dados (`localiza.locacao`) e o mesmo Genie, com nomes novos e computação **Large**:
# MAGIC
# MAGIC | App | O que faz |
# MAGIC |---|---|
# MAGIC | `app_nome` (padrão `localiza-pergunte-dados`) | *Pergunte aos dados*: responde com o **Genie One via MCP**, mostrando as definições oficiais do Unity Ontology |
# MAGIC | `mcp_nome` (padrão `mcp-localiza-detetive`) | MCP **Detetive de Carros**: busca por descrição ou foto, disponibilidade, cotação e seminovos (aparece no AI Playground) |
# MAGIC
# MAGIC Requisito: a Sessão 1 já ter rodado (dados, glossário e Genie).

# COMMAND ----------

import shutil

CAT1, SCH1 = ORIGEM.split(".", 1)
TITULO_GENIE = f"{DOM} · Aluguel, Frota e Seminovos"
GENIE = next((s_ for s_ in (api("GET", "/api/2.0/genie/spaces", query={"page_size": 100}).get("spaces") or []) if s_.get("title") == TITULO_GENIE), None)


def publicar_app_s1(nome, pasta, descricao, escopos, com_genie):
    """Copia sessao_1/<pasta> para uma pasta de deploy, escreve o app.yaml, cria/atualiza o app (Large), dá acesso ao schema e publica."""
    destino = f"/Workspace/Users/{EU}/.localiza_apps/{nome}"
    shutil.rmtree(destino, ignore_errors=True)
    shutil.copytree(f"{REPO}/sessao_1/{pasta}", destino, ignore=shutil.ignore_patterns("__pycache__", "app.yaml"))
    env = [("LZ_CATALOGO", CAT1), ("LZ_SCHEMA", SCH1), ("LZ_DOMINIO", DOM), ("LZ_DOMINIO_ID", "localiza-demo")]
    yaml = 'command: ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]\nenv:\n' + "".join(f'  - name: {k}\n    value: "{v}"\n' for k, v in env)
    yaml += "  - name: LZ_WAREHOUSE_ID\n    valueFrom: sql-warehouse\n" + ("  - name: LZ_GENIE_SPACE_ID\n    valueFrom: genie-space\n" if com_genie else "")
    with open(f"{destino}/app.yaml", "w") as f:
        f.write(yaml)
    recursos = [{"name": "sql-warehouse", "sql_warehouse": {"id": WH, "permission": "CAN_USE"}}]
    if com_genie:
        recursos.append({"name": "genie-space", "genie_space": {"name": TITULO_GENIE, "space_id": GENIE["space_id"], "permission": "CAN_RUN"}})
    spec = {"name": nome, "description": descricao, "resources": recursos, "user_api_scopes": escopos}
    if api("GET", f"/api/2.0/apps/{nome}", ok_erros=("NOT_FOUND", "does not exist")):
        api("PATCH", f"/api/2.0/apps/{nome}", body=spec)
    else:
        api("POST", "/api/2.0/apps", body={**spec, "compute_size": "LARGE"})
        print(nome, "criado (subindo a computação, ~2-4 min)")
    for _ in range(90):
        st = api("GET", f"/api/2.0/apps/{nome}")
        if (st.get("compute_status") or {}).get("state") == "ACTIVE":
            break
        if (st.get("compute_status") or {}).get("state") in ("STOPPED", "ERROR"):
            api("POST", f"/api/2.0/apps/{nome}/start", body={})
        time.sleep(10)
    if st.get("compute_size") != "LARGE":  # o PATCH não muda o tamanho: usa a API nova de update
        api("POST", f"/api/2.0/apps/{nome}/update", body={"update_mask": "compute_size", "app": {"compute_size": "LARGE"}})
        for _ in range(60):
            st = api("GET", f"/api/2.0/apps/{nome}")
            if st.get("compute_size") == "LARGE" and (st.get("compute_status") or {}).get("state") == "ACTIVE":
                break
            time.sleep(10)
    sp = st.get("service_principal_client_id")
    q(f"GRANT USE CATALOG ON CATALOG `{CAT1}` TO `{sp}`")
    q(f"GRANT USE SCHEMA, SELECT, EXECUTE ON SCHEMA `{CAT1}`.`{SCH1}` TO `{sp}`")
    dep = api("POST", f"/api/2.0/apps/{nome}/deployments", body={"source_code_path": destino, "mode": "SNAPSHOT"})
    for _ in range(90):
        d = api("GET", f"/api/2.0/apps/{nome}/deployments/{dep['deployment_id']}")
        est = (d.get("status") or {}).get("state")
        if est in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(10)
    assert est == "SUCCEEDED", f"Deploy de {nome} falhou: {d.get('status')}"
    return api("GET", f"/api/2.0/apps/{nome}").get("url")


APP_URL = MCP_URL = None
if not os.path.isdir(f"{REPO}/sessao_1/app"):
    print("⚠️ pasta sessao_1 não encontrada ao lado desta sessão: apps não publicados")
elif not GENIE:
    print(f"⚠️ Genie '{TITULO_GENIE}' não encontrado: rode a Sessão 1 antes (apps não publicados)")
else:
    if APP_NOME:
        APP_URL = publicar_app_s1(APP_NOME, "app", f"{DOM} · Pergunte aos dados: Genie One via MCP + Unity Ontology (Sessão 2, Large)",
                                  ["sql", "dashboards.genie", "serving.serving-endpoints", "ai-gateway", "catalog.catalogs:read", "catalog.schemas:read", "catalog.tables:read"], True)
    if MCP_NOME:
        MCP_URL = publicar_app_s1(MCP_NOME, "mcp", f"Detetive de Carros da {DOM} (MCP): busca por descrição ou foto, aluguel e seminovos (Sessão 2, Large)",
                                  ["sql", "serving.serving-endpoints", "catalog.catalogs:read", "catalog.schemas:read", "catalog.tables:read"], False)
    displayHTML("<b>Apps da Sessão 1 (Large):</b><ul>" + (f'<li>Pergunte aos dados: <a href="{APP_URL}" target="_blank">{APP_URL}</a></li>' if APP_URL else "")
                + (f'<li>MCP Detetive de Carros: <code>{MCP_URL}/mcp</code> (AI Playground → Tools → MCP → Databricks Apps)</li>' if MCP_URL else "") + "</ul>")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 2 · Fontes de dados
# MAGIC Os **cadastros são os da Sessão 1** (`origem_cadastros`): agências, grupos de carro, clientes e a frota de aluguel. Em cima deles, três sistemas de origem
# MAGIC gravam arquivos na **landing no S3**:
# MAGIC
# MAGIC | Origem | Formato | Pasta na landing |
# MAGIC |---|---|---|
# MAGIC | Reservas (site, app, agências) | JSON | `reservas/` |
# MAGIC | Devoluções (check-in na agência) | CSV | `devolucoes/` |
# MAGIC | CRM de clientes | eventos CDC (INSERT/UPDATE/DELETE) em JSON | `clientes_cdc/` |
# MAGIC
# MAGIC O **lote 1** é a carga histórica (12 meses). Cada execução de Job traz um lote novo, e a partir do lote 2 as reservas ganham uma coluna nova (`cupom_desconto`).
# MAGIC A telemetria dos carros (Kafka) entra só na Parte 11.

# COMMAND ----------

CADASTROS_S1 = le.carregar_cadastros(spark, ORIGEM)  # agências, grupos de carro, clientes e frota da Sessão 1
if le.proximo_lote(LANDING) == 1:
    print("lote 1 gerado:", le.gerar_lote(spark, LANDING, None, lote=1))
else:
    print("a landing já tem", le.proximo_lote(LANDING) - 1, "lote(s): reaproveitando")
for sub in ("referencia", "reservas", "devolucoes", "clientes_cdc"):
    arqs = dbutils.fs.ls(f"{LANDING}/{sub}")
    print(f"{sub:<13} {len(arqs)} item(ns): {', '.join(a.name for a in arqs[:6])}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 3 · Ingestão de arquivos do S3 com Auto Loader
# MAGIC A landing é uma pasta no **S3** registrada no Unity Catalog como **volume externo** — o mesmo arquivo é visto como `s3://…` e como `/Volumes/…`.
# MAGIC
# MAGIC ### Como subir os seus arquivos (exemplo de evolução de schema)
# MAGIC Na pasta **`sessao_2/landing_exemplo/devolucoes/`** do repositório há dois CSVs de devoluções feitas no balcão:
# MAGIC
# MAGIC | Arquivo | O que tem |
# MAGIC |---|---|
# MAGIC | `devolucoes_balcao_1.csv` | 20 devoluções com as colunas de sempre |
# MAGIC | `devolucoes_balcao_2_com_nota_cliente.csv` | 20 devoluções com uma **coluna nova: `nota_cliente`** (1 a 5) |
# MAGIC
# MAGIC Suba **um de cada vez** na pasta `devolucoes/` da landing — pelo console da AWS, pela CLI ou pela tela do volume no Catalog (**Upload to this volume**):
# MAGIC ```
# MAGIC aws s3 cp devolucoes_balcao_1.csv                    <landing_s3>/devolucoes/
# MAGIC aws s3 cp devolucoes_balcao_2_com_nota_cliente.csv   <landing_s3>/devolucoes/
# MAGIC ```
# MAGIC (`<landing_s3>` é o widget 03, ex.: `s3://baraldibucketext/localiza_landing`.) Depois de cada upload, rode a célula do Auto Loader abaixo.
# MAGIC Para **repetir a demonstração**: apague os 2 CSVs no S3 e rode a célula comentada logo depois do Auto Loader (descomente antes).
# MAGIC 1. com o primeiro arquivo, entram 20 linhas novas;
# MAGIC 2. com o segundo, o Auto Loader **detecta a coluna nova**, para, registra o schema novo e, no reinício, `nota_cliente` passa a existir em `bronze_nb_devolucoes`.
# MAGIC
# MAGIC Três jeitos de ler arquivos: **`read_files`** (explorar), **`COPY INTO`** (carga idempotente em SQL) e **Auto Loader** (incremental, com evolução de schema).

# COMMAND ----------

display(q(f"""SELECT * FROM read_files('{LANDING}/reservas', format => 'json') LIMIT 5"""))
display(q(f"""DESCRIBE QUERY SELECT * FROM read_files('{LANDING}/devolucoes', format => 'csv', header => true)"""))

# COMMAND ----------

# COPY INTO: rodar duas vezes carrega os arquivos uma vez só
q(f"CREATE TABLE IF NOT EXISTS {FQ}.devolucoes_copy_into COMMENT 'Exemplo de COPY INTO (idempotente).'")
for i in (1, 2):
    r = q(f"""COPY INTO {FQ}.devolucoes_copy_into FROM '{LANDING}/devolucoes'
              FILEFORMAT = CSV FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'true') COPY_OPTIONS ('mergeSchema' = 'true')""").collect()[0]
    print(f"execução {i}: {r['num_inserted_rows']} linhas inseridas")

# COMMAND ----------

# Auto Loader com evolução de schema (addNewColumns): roda o notebook da tarefa de ingestão do Job (jobs/06_ingestao_autoloader).
# Coluna nova → o stream para de propósito e registra o schema novo; a segunda tentativa já lê com a coluna (no Job, isso é o "retry" da tarefa).
for tentativa in (1, 2, 3):
    try:
        print(f"tentativa {tentativa}:", dbutils.notebook.run(f"{RAIZ[len('/Workspace'):]}/jobs/06_ingestao_autoloader", 1800, {"catalogo": CAT, "schema": SCH, "origem_cadastros": ORIGEM}) or "ok")
        break
    except Exception as e:  # noqa: BLE001
        print(f"tentativa {tentativa}: o Auto Loader encontrou coluna nova e reiniciou ({type(e).__name__})")
print("colunas de bronze_nb_devolucoes:", spark.table(f"{CAT}.{SCH}.bronze_nb_devolucoes").columns)
display(q(f"""SELECT replace(arquivo_origem, '{LANDING}/', '') AS arquivo, count(*) AS linhas, max(ingerido_em) AS ingerido_em
              FROM {FQ}.bronze_nb_devolucoes GROUP BY 1 ORDER BY ingerido_em DESC LIMIT 10"""))

# COMMAND ----------

# ↺ Depois de APAGAR os CSVs de exemplo no S3 (pasta devolucoes/ da landing): descomente o bloco abaixo e rode esta célula.
# Zera o que o Auto Loader já tinha lido deles (tabela + checkpoint) e recalcula as tabelas de devolução do pipeline,
# para repetir a demonstração do zero. Na próxima execução, o Auto Loader relê só os lotes gerados (sem nota_cliente).
# q(f"DROP TABLE IF EXISTS {FQ}.bronze_nb_devolucoes")
# dbutils.fs.rm(f"/Volumes/{CAT}/{SCH}/checkpoints/job_notebooks/bronze_nb_devolucoes", True)
# if PIPELINE_ID:  # se o pipeline já tinha lido os CSVs, recalcula só as duas tabelas de devolução
#     api("POST", f"/api/2.0/pipelines/{PIPELINE_ID}/updates", body={"full_refresh_selection": ["bronze_devolucoes", "silver_devolucoes"]})
# print("pronto: pode repetir o teste de upload")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 4 · Jobs e orquestração (sem pipeline declarativo)
# MAGIC Um **Job com notebooks** — o jeito "tradicional" de fazer engenharia de dados no Databricks:
# MAGIC ```
# MAGIC  gerar_lote ──► ingestao_autoloader ──► checar_novidades ──(tem linhas novas)──► transformacao_merge
# MAGIC  (arquivos       (Auto Loader → bronze_nb_*,   (condição sobre o                     (PySpark + MERGE: silver_nb_reservas
# MAGIC   no S3)          retry p/ evolução de schema)  task value)                           e CDC de clientes em clientes_merge)
# MAGIC ```
# MAGIC Recursos de orquestração: **parâmetros do Job** repassados às tarefas, **task values** entre tarefas, **condição**, **retries**, **gatilho por chegada de arquivo**
# MAGIC na landing (criado **pausado**), **regra de duração** e **notificações**. Tudo serverless. O lote 2 traz `cupom_desconto`: repare na **2ª tentativa** da ingestão.

# COMMAND ----------

JOB_NB_ID = criar_job(JOB_NB_NOME, [
    nb("gerar_lote", "01_gerar_lote"),
    nb("ingestao_autoloader", "06_ingestao_autoloader", ["gerar_lote"], max_retries=2),
    {"task_key": "checar_novidades", "depends_on": [{"task_key": "ingestao_autoloader"}],
     "condition_task": {"op": "GREATER_THAN", "left": "{{tasks.ingestao_autoloader.values.linhas_novas}}", "right": "0"}},
    nb("transformacao_merge", "07_transformacao", [{"task_key": "checar_novidades", "outcome": "true"}]),
], "Localiza · Sessão 2: ETL com notebooks (Auto Loader + PySpark + MERGE), sem pipeline declarativo. Dados fictícios.")
if RODAR_JOBS:
    RUN_NB = rodar_job(JOB_NB_ID)
    display(q(f"SELECT count(*) reservas, count(cupom_desconto) com_cupom FROM {FQ}.bronze_nb_reservas"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 5 · Pipeline declarativo (Lakeflow Spark Declarative Pipelines)
# MAGIC O mesmo fluxo da Parte 4, agora **declarado**: você diz *o que* cada tabela é e o Lakeflow cuida de ordem, checkpoints, retries, evolução de schema e paralelismo.
# MAGIC
# MAGIC | Arquivo | Camada | Destaques |
# MAGIC |---|---|---|
# MAGIC | `01_bronze_arquivos.sql` | bronze | Auto Loader (`STREAM read_files`) com evolução de schema; cadastros como materialized views |
# MAGIC | `02_silver.sql` | silver | tipagem, **expectations**, clientes com **AUTO CDC SCD tipo 2** |
# MAGIC | `03_gold.sql` | gold | materialized views com atualização incremental |
# MAGIC | `04_kafka_bronze.py` + `05_kafka_telemetria.sql` | bronze → gold | telemetria do Kafka (entram no pipeline na Parte 11) |
# MAGIC
# MAGIC Serverless, sem cluster para configurar.

# COMMAND ----------

KAFKA_PIPE = ["04_kafka_bronze.py", "05_kafka_telemetria.sql"]
COM_KAFKA = KAFKA_MODO == "kafka" or spark.catalog.tableExists(f"{CAT}.{SCH}.kafka_topico_telemetria")  # depois da Parte 11, a telemetria fica no pipeline
arquivos = ["01_bronze_arquivos.sql", "02_silver.sql", "03_gold.sql"] + (KAFKA_PIPE if COM_KAFKA else [])
spec = {
    "name": PIPELINE_NOME, "catalog": CAT, "schema": SCH, "serverless": True, "continuous": False, "development": False, "channel": "CURRENT",
    "libraries": [{"file": {"path": f"{RAIZ}/pipeline/{a}"}} for a in arquivos],
    "configuration": {"landing": LANDING, "kafka_modo": KAFKA_MODO, "kafka_bootstrap": KAFKA_BOOT, "kafka_topico": TOPICO,
                      "kafka_secret_scope": KAFKA_SCOPE, "kafka_tabela_simulada": f"{CAT}.{SCH}.kafka_topico_telemetria"},
    "tags": TAGS,
    "notifications": [{"email_recipients": [EMAIL], "alerts": ["on-update-failure", "on-update-fatal-failure", "on-flow-failure"]}],
}
existente = next((p for p in w.pipelines.list_pipelines(filter=f"name LIKE '{PIPELINE_NOME}'") if p.name == PIPELINE_NOME), None)
if existente:
    PIPELINE_ID = existente.pipeline_id
    try:
        api("PUT", f"/api/2.0/pipelines/{PIPELINE_ID}", body={**spec, "id": PIPELINE_ID})
    except DatabricksError as e:  # workspaces sem tags em pipelines
        api("PUT", f"/api/2.0/pipelines/{PIPELINE_ID}", body={**{k: v for k, v in spec.items() if k != "tags"}, "id": PIPELINE_ID})
else:
    try:
        PIPELINE_ID = api("POST", "/api/2.0/pipelines", body=spec)["pipeline_id"]
    except DatabricksError as e:
        if "tags" not in str(e).lower():
            raise
        PIPELINE_ID = api("POST", "/api/2.0/pipelines", body={k: v for k, v in spec.items() if k != "tags"})["pipeline_id"]
print("pipeline:", PIPELINE_ID)


rodar_pipeline(PIPELINE_ID)
displayHTML(link(f"/pipelines/{PIPELINE_ID}", "Abrir o pipeline (grafo, métricas e qualidade) ↗"))
display(q(f"""SELECT table_name, comment FROM `{CAT}`.information_schema.tables
              WHERE table_schema = '{SCH}' AND (table_name RLIKE '^(bronze|silver|gold|ref)_') ORDER BY 1"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 5.1 · Declarativo × notebooks: AUTO CDC × MERGE
# MAGIC Os **mesmos eventos** do CRM foram aplicados de dois jeitos: na Parte 4 com `MERGE INTO` escrito à mão (`clientes_merge`) e aqui com **AUTO CDC**
# MAGIC (`silver_clientes`, que ainda guarda o histórico em SCD tipo 2). A foto atual tem que bater.

# COMMAND ----------

if spark.catalog.tableExists(f"{CAT}.{SCH}.clientes_merge"):
    display(q(f"""SELECT (SELECT count(*) FROM {FQ}.clientes_merge) AS clientes_merge_notebook,
                         (SELECT count(*) FROM {FQ}.silver_clientes WHERE __END_AT IS NULL) AS auto_cdc_versao_atual,
                         (SELECT count(*) FROM (SELECT cliente_id, cidade, uf, segmento FROM {FQ}.clientes_merge
                                                EXCEPT SELECT cliente_id, cidade, uf, segmento FROM {FQ}.silver_clientes WHERE __END_AT IS NULL)) AS diferencas,
                         (SELECT count(*) FROM {FQ}.silver_clientes WHERE __END_AT IS NOT NULL) AS versoes_antigas_so_no_scd2"""))
else:
    print("rode a Parte 4 (Job com notebooks) para comparar")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 6 · Qualidade no pipeline: expectations
# MAGIC Regras estruturais declaradas junto com as tabelas (`CONSTRAINT … EXPECT`): descartam a linha ou só registram, e são medidas a cada atualização no **event log**.

# COMMAND ----------

# 6 · métricas das expectations, direto do event log do pipeline
display(q(f"""
WITH ev AS (
  SELECT timestamp, explode(from_json(details:flow_progress.data_quality.expectations,
         'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) AS e
  FROM event_log('{PIPELINE_ID}') WHERE event_type = 'flow_progress' AND details:flow_progress.data_quality.expectations IS NOT NULL)
SELECT e.dataset AS tabela, e.name AS regra, sum(e.passed_records) AS aprovadas, sum(e.failed_records) AS reprovadas,
       round(100 * sum(e.failed_records) / nullif(sum(e.passed_records) + sum(e.failed_records), 0), 2) AS pct_reprovado
FROM ev GROUP BY ALL ORDER BY reprovadas DESC"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 7 · DQX (Databricks Labs)
# MAGIC Regras de **negócio** declarativas, com **quarentena** e o motivo de cada linha. Três jeitos de chegar às regras:
# MAGIC
# MAGIC | | Como as regras surgem | IA? |
# MAGIC |---|---|---|
# MAGIC | 7.1 | escritas à mão, aplicadas em `silver_reservas` com quarentena | não |
# MAGIC | 7.2 | **profiler**: sugere regras olhando a estatística dos dados | não |
# MAGIC | 7.3 | **GenAI**: regras descritas em português, geradas por um LLM | **sim** |

# COMMAND ----------

# 7.1 · DQX sem IA: regras de negócio + quarentena (as mesmas regras rodam na tarefa validar_dqx do Job)
print(json.dumps(le.CHECAGENS_RESERVAS[:3], ensure_ascii=False, indent=1), "…")
RESUMO_DQX, POR_REGRA = le.validar_reservas(spark, w, FQ)
print(RESUMO_DQX)
display(POR_REGRA)
display(q(f"SELECT reserva_id, cliente_id, canal, valor_diaria, data_retirada, data_devolucao_prevista, _errors, _warnings FROM {FQ}.reservas_quarentena WHERE size(_errors) > 0 LIMIT 10"))
q(f"""CREATE TABLE IF NOT EXISTS {FQ}.historico_qualidade (executado_em TIMESTAMP, total BIGINT, quarentena BIGINT, pct_quarentena DOUBLE, origem STRING)
      COMMENT 'Histórico das validações do DQX (uma linha por execução).'""")
q(f"INSERT INTO {FQ}.historico_qualidade VALUES (current_timestamp(), {RESUMO_DQX['total']}, {RESUMO_DQX['quarentena_erro']}, {RESUMO_DQX['pct_quarentena']}, 'notebook')")

# COMMAND ----------

# 7.2 · DQX profiler: sugere regras olhando os dados (para revisar e promover às regras oficiais)
from databricks.labs.dqx.profiler.generator import DQGenerator
from databricks.labs.dqx.profiler.profiler import DQProfiler

amostra = spark.table(f"{CAT}.{SCH}.silver_devolucoes").drop("ingerido_em")
_, perfis = DQProfiler(w).profile(amostra, options={"sample_fraction": 0.3, "limit": 5000})
sugestoes = DQGenerator(w).generate_dq_rules(perfis, criticality="warn")
print(f"{len(sugestoes)} regras sugeridas para silver_devolucoes:")
display(pd.DataFrame([{"regra": s.get("name"), "funcao": s["check"]["function"], "argumentos": json.dumps(s["check"].get("arguments", {}), ensure_ascii=False, default=str)} for s in sugestoes]))

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7.3 · DQX com GenAI: regras descritas em português
# MAGIC Em **7.1** as regras foram **escritas à mão** (sem IA) e em **7.2** sugeridas pelo **profiler** (estatística, sem IA).
# MAGIC Aqui as regras de negócio são **descritas em linguagem natural** e o DQX, com um **LLM** (`modelo_dqx`), lê o schema da tabela e gera as checagens
# MAGIC no formato do DQX — só as regras válidas são mantidas. Em seguida elas são aplicadas em `silver_devolucoes`. Revise antes de promover para produção.

# COMMAND ----------

PEDIDO_REGRAS = ("Devoluções de carros alugados. km_rodados não pode ser negativo e raramente passa de 10000 por locação; "
                 "nivel_combustivel vai de 0 a 8 (oitavos do tanque); valor_total deve ser maior que zero e menor que 50000; "
                 "data_devolucao não pode estar no futuro; contrato_id e reserva_id são obrigatórios e contrato_id é único; "
                 "placa segue o padrão Mercosul: 3 letras, 1 número, 1 letra e 2 números.")
try:
    from databricks.labs.dqx.config import InputConfig, LLMModelConfig
    from databricks.labs.dqx.engine import DQEngine
    from pyspark.sql import functions as F

    t0 = time.time()
    gerador_ia = DQGenerator(w, spark, llm_model_config=LLMModelConfig(model_name=f"databricks/{MODELO_DQX}", max_tokens=4000))
    REGRAS_IA = gerador_ia.generate_dq_rules_ai_assisted(user_input=PEDIDO_REGRAS, input_config=InputConfig(location=f"{CAT}.{SCH}.silver_devolucoes"))
    print(f"pedido: {PEDIDO_REGRAS}\n\n{len(REGRAS_IA)} regras geradas pelo LLM ({MODELO_DQX}) em {time.time() - t0:.0f} s")
    display(pd.DataFrame([{"criticidade": r_.get("criticality"), "funcao": r_["check"]["function"],
                           "argumentos": json.dumps(r_["check"].get("arguments", {}), ensure_ascii=False, default=str)} for r_ in REGRAS_IA]))
    aplicado = DQEngine(w, spark).apply_checks_by_metadata(spark.table(f"{CAT}.{SCH}.silver_devolucoes"), REGRAS_IA)
    display(aplicado.select(F.explode(F.concat(F.coalesce("_errors", F.array()), F.coalesce("_warnings", F.array()))).alias("r"))
                    .groupBy(F.col("r.name").alias("regra_gerada_pela_ia")).count().orderBy(F.desc("count")))
except Exception as e:  # noqa: BLE001
    print("⚠️ DQX com IA não rodou (modelo indisponível ou sem suporte a temperature?):", str(e)[:400])

# COMMAND ----------

# MAGIC %md
# MAGIC ### 7.4 · Job de orquestração: notebook + pipeline declarativo + DQX
# MAGIC ```
# MAGIC  gerar_lote ──► pipeline_medalhao ──► validar_dqx ──► checar_qualidade ──(acima do limite)──► alerta_qualidade (falha → e-mail)
# MAGIC  (notebook)      (Lakeflow SDP)        (DQX)          (condição: quarentena ≤ limite)
# MAGIC ```
# MAGIC Tarefas de tipos diferentes no mesmo Job (notebook, pipeline e condição), com *task values*, gatilho por chegada de arquivo (pausado) e notificações.

# COMMAND ----------

JOB_ID = criar_job(JOB_NOME, [
    nb("gerar_lote", "01_gerar_lote"),
    {"task_key": "pipeline_medalhao", "pipeline_task": {"pipeline_id": PIPELINE_ID, "full_refresh": False}, "depends_on": [{"task_key": "gerar_lote"}]},
    nb("validar_dqx", "02_validar_dqx", ["pipeline_medalhao"]),
    {"task_key": "checar_qualidade", "depends_on": [{"task_key": "validar_dqx"}],
     "condition_task": {"op": "LESS_THAN_OR_EQUAL", "left": "{{tasks.validar_dqx.values.pct_quarentena}}", "right": "{{job.parameters.limite_quarentena_pct}}"}},
    nb("alerta_qualidade", "03_alerta_qualidade", [{"task_key": "checar_qualidade", "outcome": "false"}], max_retries=0),
], "Localiza · Sessão 2: lote novo (notebook) → pipeline declarativo → DQX → condição de qualidade → alerta. Dados fictícios.")
if RODAR_JOBS:
    RUN = rodar_job(JOB_ID)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 8 · Monitoramento de qualidade
# MAGIC - **Data profiling (Lakehouse Monitoring)** em `reservas_validadas` (saída do DQX): perfil por dia e por semana, fatiado por canal, grupo e status, com **drift** entre janelas.
# MAGIC   Gera duas tabelas de métricas e um **dashboard** pronto.
# MAGIC - **Detecção de anomalias** no schema da sessão: aprende o padrão de **atualização** e de **volume** de cada tabela e avisa quando algo foge disso.

# COMMAND ----------

tab = w.tables.get(f"{CAT}.{SCH}.reservas_validadas")
sch_id = w.schemas.get(f"{CAT}.{SCH}").schema_id
MON = api("GET", f"/api/data-quality/v1/monitors/table/{tab.table_id}", ok_erros=("NOT_FOUND", "does not exist"))
if not MON:
    MON = api("POST", "/api/data-quality/v1/monitors", body={"object_type": "table", "object_id": tab.table_id, "data_profiling_config": {
        "output_schema_id": sch_id, "assets_dir": f"/Workspace/Users/{EU}/localiza_monitoramento",
        "time_series": {"timestamp_column": "data_reserva", "granularities": ["AGGREGATION_GRANULARITY_1_DAY", "AGGREGATION_GRANULARITY_1_WEEK"]},
        "slicing_exprs": ["canal", "grupo_id", "status"],
        "notification_settings": {"on_failure": {"email_addresses": [EMAIL]}}}})
    print("monitor criado em", f"{CAT}.{SCH}.reservas_validadas")
    print("a primeira análise começa sozinha (leva alguns minutos)")
else:  # monitor já existia: recalcula com os dados novos
    REFRESH = api("POST", f"/api/data-quality/v1/monitors/table/{tab.table_id}/refreshes", body={"object_type": "table", "object_id": tab.table_id},
                  ok_erros=("already", "not supported when", "PENDING", "RUNNING"))
    print("refresh do perfil:", (REFRESH or {}).get("refresh_id") or "já em andamento", "(o Job atualiza de novo a cada execução)")
try:
    if not api("GET", f"/api/data-quality/v1/monitors/schema/{sch_id}", ok_erros=("NOT_FOUND", "does not exist", "cannot find")):
        api("POST", "/api/data-quality/v1/monitors", body={"object_type": "schema", "object_id": sch_id, "anomaly_detection_config": {}},
            ok_erros=("already exists", "ALREADY_EXISTS"))
    print("detecção de anomalias ligada em", f"{CAT}.{SCH}")
except DatabricksError as e:
    print("detecção de anomalias não foi ligada:", str(e)[:200])
MON = api("GET", f"/api/data-quality/v1/monitors/table/{tab.table_id}") or {}
DASH_MON = (MON.get("data_profiling_config") or {}).get("dashboard_id")
displayHTML(link(f"/explore/data/{CAT}/{SCH}/reservas_validadas?activeTab=quality", "Qualidade de reservas_validadas no Catalog ↗")
            + (" · " + link(f"/dashboardsv3/{DASH_MON}", "dashboard do monitor ↗") if DASH_MON else ""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 9 · Consumo e observabilidade com system tables
# MAGIC Tudo o que roda na plataforma vira dado consultável em SQL (`system.*`): execuções, custo, consultas, linhagem e auditoria.
# MAGIC > Custos (`system.billing`) chegam com algumas horas de atraso; execuções e linhagem, em minutos.

# COMMAND ----------

# 9.1 · execuções do Job e duração de cada tarefa
display(q(f"""
SELECT CASE t.job_id WHEN '{JOB_ID}' THEN 'orquestração' ELSE 'ETL com notebooks' END AS job, t.task_key AS tarefa, count(*) AS execucoes, round(avg(t.execution_duration_seconds), 0) AS seg_medio,
       max(t.period_end_time) AS ultima, collect_set(t.result_state) AS resultados
FROM system.lakeflow.job_task_run_timeline t
WHERE t.job_id IN ('{JOB_ID}', '{JOB_NB_ID}') AND t.period_start_time >= current_date() - 7
GROUP BY ALL ORDER BY ultima DESC"""))
display(q(f"""
SELECT update_type, trigger_type, result_state, period_start_time, round((unix_timestamp(period_end_time) - unix_timestamp(period_start_time)) / 60, 1) AS minutos
FROM system.lakeflow.pipeline_update_timeline WHERE pipeline_id = '{PIPELINE_ID}' ORDER BY period_start_time DESC LIMIT 10"""))

# COMMAND ----------

# 9.2 · custo: DBUs e US$ (preço de tabela) — do Job, do pipeline e do workspace inteiro
display(q(f"""
WITH u AS (
  SELECT u.usage_date, u.billing_origin_product AS produto, u.sku_name,
         CASE WHEN u.usage_metadata.job_id = '{JOB_ID}' THEN 'Job de orquestração'
              WHEN u.usage_metadata.job_id = '{JOB_NB_ID}' THEN 'Job com notebooks'
              WHEN u.usage_metadata.dlt_pipeline_id = '{PIPELINE_ID}' THEN 'Pipeline medalhão'
              WHEN u.usage_metadata.warehouse_id = '{WH}' THEN 'SQL warehouse (dbt e consultas)' ELSE 'Outros' END AS recurso,
         u.usage_quantity * p.pricing.effective_list.default AS usd, u.usage_quantity AS dbus
  FROM system.billing.usage u
  JOIN system.billing.list_prices p ON p.sku_name = u.sku_name AND u.usage_end_time >= p.price_start_time AND (p.price_end_time IS NULL OR u.usage_end_time < p.price_end_time)
  WHERE u.workspace_id = '{WS_ID}' AND u.usage_date >= current_date() - 30)
SELECT recurso, produto, round(sum(dbus), 1) AS dbus, round(sum(usd), 2) AS usd_lista
FROM u WHERE recurso <> 'Outros' OR produto IN ('JOBS', 'DLT', 'SQL', 'LAKEBASE', 'MODEL_SERVING', 'APPS')
GROUP BY ALL ORDER BY recurso = 'Outros', usd_lista DESC"""))

# COMMAND ----------

# 9.3 · consultas que tocaram os schemas da sessão (quem, de onde, quanto leu)
display(q(f"""
SELECT coalesce(query_source.job_info.job_id, query_source.pipeline_info.pipeline_id, client_application, 'outro') AS origem,
       executed_by, count(*) AS consultas, round(sum(total_duration_ms) / 1000, 1) AS segundos,
       round(sum(read_bytes) / 1e6, 1) AS mb_lidos, max(end_time) AS ultima
FROM system.query.history
WHERE start_time >= now() - INTERVAL 1 DAY AND (statement_text ILIKE '%{SCH}%') AND workspace_id = '{WS_ID}'
GROUP BY ALL ORDER BY consultas DESC LIMIT 15"""))

# COMMAND ----------

# 9.4 · linhagem: de onde vem cada tabela e quem a escreveu (pipeline, job, notebook, dbt)
display(q(f"""
SELECT DISTINCT coalesce(nullif(source_table_full_name, ''), nullif(source_path, '')) AS origem, target_table_full_name AS destino, entity_type AS escrito_por
FROM system.access.table_lineage
WHERE event_date >= current_date() - 2 AND target_table_catalog = '{CAT}' AND target_table_schema IN ('{SCH}', '{SCH_MARTS}')
  AND coalesce(nullif(source_table_full_name, ''), nullif(source_path, '')) IS NOT NULL
ORDER BY destino"""))

# COMMAND ----------

# 9.5 · auditoria: quem fez o quê com os objetos da sessão (eventos do Unity Catalog são da conta: workspace_id = 0)
display(q(f"""
SELECT date_trunc('HOUR', event_time) AS hora, service_name AS servico, action_name AS acao, user_identity.email AS usuario, count(*) AS eventos
FROM system.access.audit
WHERE event_date >= current_date() - 1 AND to_json(request_params) LIKE '%{CAT}.{SCH}%'
GROUP BY ALL ORDER BY hora DESC, eventos DESC LIMIT 20"""))

# COMMAND ----------

# MAGIC %md ## Resumo

# COMMAND ----------

def conta(t):
    try:
        return f"{q(f'SELECT count(*) FROM {t}').collect()[0][0]:,}".replace(",", ".")
    except Exception:  # noqa: BLE001
        return "—"


linhas = [("Apps da Sessão 1 (Large)", f"{APP_NOME} · {MCP_NOME}", (f'<a href="{APP_URL}" target="_blank">abrir o app</a>' if APP_URL else "")),
          ("Landing no S3", LANDING_S3, link(f"/explore/data/volumes/{CAT}/{SCH}/{VOL}", "volume")),
          ("Bronze (notebooks) · devoluções", conta(f"{FQ}.bronze_nb_devolucoes"), link(f"/explore/data/{CAT}/{SCH}/bronze_nb_devolucoes", "tabela")),
          ("Silver · reservas (pipeline)", conta(f"{FQ}.silver_reservas"), link(f"/explore/data/{CAT}/{SCH}/silver_reservas", "tabela")),
          ("Silver · clientes (AUTO CDC SCD 2)", conta(f"{FQ}.silver_clientes"), link(f"/explore/data/{CAT}/{SCH}/silver_clientes", "tabela")),
          ("DQX · quarentena", f"{RESUMO_DQX['pct_quarentena']}%", link(f"/explore/data/{CAT}/{SCH}/reservas_quarentena", "tabela")),
          ("Pipeline medalhão", PIPELINE_ID, link(f"/pipelines/{PIPELINE_ID}", "abrir")),
          ("Job com notebooks", str(JOB_NB_ID), link(f"/jobs/{JOB_NB_ID}", "abrir")),
          ("Job de orquestração", str(JOB_ID), link(f"/jobs/{JOB_ID}", "abrir"))]
displayHTML("<h3>Localiza · engenharia de dados</h3><table style='border-collapse:collapse;font-family:sans-serif'>"
            + "".join(f"<tr><td style='padding:6px 14px;border-bottom:1px solid #eee'><b>{a}</b></td><td style='padding:6px 14px;border-bottom:1px solid #eee'>{b}</td>"
                      f"<td style='padding:6px 14px;border-bottom:1px solid #eee'>{c}</td></tr>" for a, b, c in linhas) + "</table>")

# COMMAND ----------

# Parar aqui? Com o widget 00 = nao, o Run all termina nesta célula: dbt, Kafka, Real-Time Mode e Zerobus ficam para rodar à mão (células abaixo).
if not PARTES_FINAIS:
    dbutils.notebook.exit("Parado antes da Parte 10 (widget 00 = nao). Rode as células abaixo quando quiser mostrar dbt, Kafka, Real-Time Mode e Zerobus.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 10 · dbt (à parte)
# MAGIC Projeto em `dbt_localiza/`: **staging** (views) → **marts** (tabelas), `fct_locacoes` **incremental por MERGE**, testes genéricos e singulares,
# MAGIC e as descrições do dbt viram **comentários no Unity Catalog** (`persist_docs`). Roda como **tarefa dbt serverless** num SQL warehouse,
# MAGIC sem cluster e sem instalar nada. Fica **à parte** do Job de orquestração.

# COMMAND ----------

DBT_VARS = json.dumps({"catalogo_origem": CAT, "schema_origem": SCH})
DBT_TASK = {"task_key": "dbt_build", "environment_key": "dbt",
            "dbt_task": {"project_directory": f"{RAIZ}/dbt_localiza", "source": "WORKSPACE", "warehouse_id": WH, "catalog": CAT, "schema": SCH_MARTS,
                         "commands": [f"dbt build --vars '{DBT_VARS}'"]}}
DBT_ENV = {"environment_key": "dbt", "spec": {"environment_version": "4", "dependencies": ["dbt-databricks>=1.10,<2"]}}


def rodar_avulso(nome, tarefas, ambientes=(), limite=1800):
    run_id = api("POST", "/api/2.2/jobs/runs/submit", body={"run_name": nome, "tasks": tarefas, "environments": list(ambientes)})["run_id"]
    t0 = time.time()
    while time.time() - t0 < limite:
        r = api("GET", "/api/2.2/jobs/runs/get", query={"run_id": run_id})
        if r["state"]["life_cycle_state"] in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED"):
            break
        time.sleep(10)
    return r


r = rodar_avulso("localiza · dbt build (notebook)", [DBT_TASK], [DBT_ENV])
saida = api("GET", "/api/2.2/jobs/runs/get-output", query={"run_id": r["tasks"][0]["run_id"]})
log = saida.get("logs") or saida.get("error_trace") or saida.get("error") or ""
print("\n".join(l for l in log.splitlines() if any(k in l for k in ("OK created", "PASS", "WARN", "ERROR", "FAIL", "Done.", "Completed", "incremental")))[-6000:])
assert r["state"].get("result_state") == "SUCCESS", f"dbt falhou: {r['state']}"
display(q(f"SHOW TABLES IN {FQM}"))
display(q(f"SELECT * FROM {FQM}.mart_desempenho_agencia ORDER BY mes DESC, receita_realizada DESC LIMIT 10"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 11 · Kafka: telemetria dos carros conectados
# MAGIC - `kafka_modo = kafka`: lê o tópico real (Confluent, MSK, Event Hubs…) com `spark.readStream.format("kafka")` — basta preencher o bootstrap e o secret scope.
# MAGIC - `kafka_modo = simulado` (padrão): sem broker disponível, os eventos ficam numa tabela com o **mesmo formato de um registro Kafka**
# MAGIC   (`key`, `value`, `topic`, `partition`, `offset`, `timestamp`). O código de parse é idêntico.
# MAGIC
# MAGIC No fim, a telemetria **entra no pipeline declarativo** (`04_kafka_bronze.py` + `05_kafka_telemetria.sql`) e os próximos lotes já publicam no tópico.
# MAGIC
# MAGIC > Produtores que só precisam levar eventos para o lakehouse podem escrever direto numa tabela Delta pelo **Zerobus** (API compatível com produtor Kafka), sem broker.

# COMMAND ----------

KAFKA = {"modo": KAFKA_MODO, "topico": TOPICO, "tabela_simulada": f"{FQ}.kafka_topico_telemetria"}
if KAFKA_MODO == "kafka":
    assert KAFKA_BOOT, "Informe kafka_bootstrap (ex.: pkc-xxxx.us-east-2.aws.confluent.cloud:9092)."
    _u = dbutils.secrets.get(KAFKA_SCOPE, "kafka_usuario") if KAFKA_SCOPE else None
    _s = dbutils.secrets.get(KAFKA_SCOPE, "kafka_senha") if KAFKA_SCOPE else None
    KAFKA["opcoes"] = le.opcoes_kafka(KAFKA_BOOT, _u, _s)
le.carregar_cadastros(spark, ORIGEM)
if KAFKA_MODO == "kafka" or not spark.catalog.tableExists(f"{CAT}.{SCH}.kafka_topico_telemetria"):
    print("telemetria publicada:", le.publicar_telemetria(spark, KAFKA, lote=1), "eventos")

# COMMAND ----------

from pyspark.sql import functions as F

if KAFKA_MODO == "kafka":
    bruto = spark.read.format("kafka").options(**KAFKA["opcoes"]).option("subscribe", TOPICO).option("startingOffsets", "earliest").load()
else:
    bruto = spark.table(KAFKA["tabela_simulada"])
ESQUEMA = "placa STRING, ts TIMESTAMP, lat DOUBLE, lon DOUBLE, velocidade_kmh DOUBLE, odometro_km BIGINT, combustivel_pct INT, motor_ligado BOOLEAN, evento STRING"
tele = bruto.select(F.from_json(F.col("value").cast("string"), ESQUEMA).alias("t"), "partition", "offset").select("t.*", "partition", "offset")
print("registros no tópico:", bruto.count())
display(tele.limit(5))
# janela de 15 minutos: eventos de risco por tipo (no pipeline isso vira uma tabela gold)
display(tele.where("evento <> 'normal'").groupBy(F.window("ts", "15 minutes").alias("janela"), "evento").count().orderBy(F.desc("janela")).limit(12))

# COMMAND ----------

# a telemetria entra no pipeline declarativo: bronze (Kafka) → silver (JSON → colunas, expectations) → gold (eventos por hora)
spec["libraries"] = [{"file": {"path": f"{RAIZ}/pipeline/{a}"}} for a in ["01_bronze_arquivos.sql", "02_silver.sql", "03_gold.sql"] + KAFKA_PIPE]
try:
    api("PUT", f"/api/2.0/pipelines/{PIPELINE_ID}", body={**spec, "id": PIPELINE_ID})
except DatabricksError:
    api("PUT", f"/api/2.0/pipelines/{PIPELINE_ID}", body={**{k: v for k, v in spec.items() if k != "tags"}, "id": PIPELINE_ID})
rodar_pipeline(PIPELINE_ID)
display(q(f"SELECT evento, sum(eventos) eventos, sum(carros) carros FROM {FQ}.gold_telemetria_hora GROUP BY 1 ORDER BY 2 DESC"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 12 · Spark Real-Time Mode → Lakebase: alerta de velocidade em milissegundos
# MAGIC Telemetria do Kafka → filtro (> 130 km/h) + modelo e grupo do carro (broadcast join com a frota da Sessão 1) → **gravação direta no Postgres do Lakebase** (o Lakebase entra aqui como destino do streaming)
# MAGIC (conector nativo `postgresql`). O **Real-Time Mode** processa registro a registro, em vez de micro-lotes: a latência de ponta a ponta fica em **milissegundos**.
# MAGIC
# MAGIC - Código em `jobs/05_tempo_real`. Origem: o tópico Kafka real (`kafka_modo = kafka`) ou, sem broker, a fonte `rate` gerando eventos.
# MAGIC - RTM exige **cluster clássico dedicado** (DBR 18.3+, sem Photon, autoscaling ou spot) e fica sempre ligado em produção.
# MAGIC   Aqui o cluster sobe só pelo tempo da demonstração (`rtm_minutos`) e desliga sozinho.

# COMMAND ----------

RTM_OK = False


def esperar_op(op, rotulo, limite=900):
    t0 = time.time()
    while not op.get("done"):
        if time.time() - t0 > limite:
            raise TimeoutError(rotulo)
        time.sleep(8)
        op = api("GET", f"/api/2.0/postgres/{op['name']}")
    if op.get("error"):
        raise RuntimeError(f"{rotulo}: {op['error']}")
    return op.get("response") or {}


if LB_PROJ and RTM_MIN > 0:
    if not api("GET", f"/api/2.0/postgres/projects/{LB_PROJ}", ok_erros=("NOT_FOUND", "does not exist")):
        print("criando o projeto Lakebase", LB_PROJ, "(Postgres 17)…")
        esperar_op(api("POST", "/api/2.0/postgres/projects", body={"spec": {"display_name": "Localiza · alertas em tempo real", "pg_version": 17}},
                       query={"project_id": LB_PROJ}), "create-project")
    for _ in range(60):
        ep = api("GET", f"/api/2.0/postgres/projects/{LB_PROJ}/branches/production/endpoints/primary", ok_erros=("NOT_FOUND",)) or {}
        if (ep.get("status") or {}).get("hosts", {}).get("host"):
            break
        time.sleep(5)
    with le.conectar_lakebase(w, LB_PROJ, EU) as conn:
        conn.execute("""
          CREATE SCHEMA IF NOT EXISTS tempo_real;
          CREATE TABLE IF NOT EXISTS tempo_real.alertas_excesso_velocidade (
            alerta_id text PRIMARY KEY, placa text NOT NULL, modelo text, grupo_id text, velocidade_kmh double precision, lat double precision, lon double precision,
            gerado_em timestamptz NOT NULL, nivel text, gravado_em timestamptz NOT NULL DEFAULT clock_timestamp());
          CREATE INDEX IF NOT EXISTS ix_alertas_gravado ON tempo_real.alertas_excesso_velocidade (gravado_em DESC);""")
        inicio_rtm = conn.execute("SELECT clock_timestamp()").fetchone()[0]
    # cluster clássico dedicado, do tamanho da demonstração (1 worker de 4 vCPUs: 2 partições de origem, sem shuffle)
    tipos = {n.node_type_id for n in w.clusters.list_node_types().node_types}
    NO = next((n for n in ["m5d.xlarge", "m6id.xlarge", "i3.xlarge", "m5.xlarge", "Standard_D4ds_v5", "Standard_DS3_v2", "n2-standard-4"] if n in tipos), None) \
        or w.clusters.select_node_type(min_cores=4, local_disk=False)
    versoes = {v.key for v in w.clusters.spark_versions().versions}
    DBR = "18.x-scala2.13" if "18.x-scala2.13" in versoes else w.clusters.select_spark_version(latest=True, long_term_support=True)
    cluster = {"spark_version": DBR, "node_type_id": NO, "num_workers": 1, "data_security_mode": "SINGLE_USER", "single_user_name": EU,
               "runtime_engine": "STANDARD", "spark_conf": {"spark.databricks.streaming.realTimeMode.enabled": "true"},
               "custom_tags": {"projeto": "localiza-poc", "uso": "real-time-mode"}}
    if "cloud.databricks.com" in HOST:
        cluster["aws_attributes"] = {"availability": "ON_DEMAND"}
    elif "azuredatabricks.net" in HOST:
        cluster["azure_attributes"] = {"availability": "ON_DEMAND_AZURE"}
    print(f"subindo cluster RTM ({NO}, {DBR}) por {RTM_MIN} min de streaming…")
    params_rtm = {"catalogo": CAT, "schema": SCH, "volume": VOL, "kafka_modo": KAFKA_MODO, "kafka_bootstrap": KAFKA_BOOT, "kafka_topico": TOPICO,
                  "kafka_secret_scope": KAFKA_SCOPE, "lakebase": LB_PROJ, "rtm_minutos": str(RTM_MIN), "origem_cadastros": ORIGEM}
    r = rodar_avulso("localiza · Spark Real-Time Mode", [{"task_key": "rtm", "new_cluster": cluster,
                     "notebook_task": {"notebook_path": f"{RAIZ}/jobs/05_tempo_real", "source": "WORKSPACE", "base_parameters": params_rtm}}],
                     limite=int(RTM_MIN * 60) + 1500)
    print("execução RTM:", r["state"].get("result_state"), r["state"].get("state_message", "")[:300])
    RTM_OK = r["state"].get("result_state") == "SUCCESS"
    with le.conectar_lakebase(w, LB_PROJ, EU) as conn:
        lat = conn.execute("""SELECT count(*) alertas,
                                     round(percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM gravado_em - gerado_em) * 1000)::numeric, 1) p50_ms,
                                     round(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM gravado_em - gerado_em) * 1000)::numeric, 1) p95_ms,
                                     round(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM gravado_em - gerado_em) * 1000)::numeric, 1) p99_ms,
                                     count(*) FILTER (WHERE nivel = 'crítico') criticos
                              FROM tempo_real.alertas_excesso_velocidade
                              WHERE gravado_em >= %s  -- regime estável: o último minuto (a partida do stream represa os primeiros eventos)
                                AND gerado_em > (SELECT max(gerado_em) - interval '60 seconds' FROM tempo_real.alertas_excesso_velocidade)""", (inicio_rtm,)).fetchone()
        total_rtm = conn.execute("SELECT count(*) FROM tempo_real.alertas_excesso_velocidade WHERE gravado_em >= %s", (inicio_rtm,)).fetchone()[0]
        ultimos = conn.execute("""SELECT placa, modelo, velocidade_kmh, nivel, gerado_em, gravado_em,
                                         round((extract(epoch FROM gravado_em - gerado_em) * 1000)::numeric, 1) latencia_ms
                                  FROM tempo_real.alertas_excesso_velocidade ORDER BY gravado_em DESC LIMIT 10""").fetchall()
    print(f"alertas gravados nesta execução: {total_rtm} · latência evento → Postgres no último minuto ({lat[0]} alertas): "
          f"p50 {lat[1]} ms · p95 {lat[2]} ms · p99 {lat[3]} ms · críticos (≥ 150 km/h) {lat[4]}")
    display(pd.DataFrame(ultimos, columns=["placa", "modelo", "velocidade_kmh", "nivel", "gerado_em", "gravado_em", "latencia_ms"]))
else:
    print("Real-Time Mode pulado (precisa do projeto Lakebase e de rtm_minutos > 0)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 13 · Zerobus: eventos do app gravados direto em Delta
# MAGIC O **Zerobus Ingest** recebe eventos por *push* (SDK, REST ou API compatível com produtor Kafka) e grava direto numa tabela Delta do Unity Catalog —
# MAGIC sem broker, sem cluster de ingestão e sem pipeline. Os dados ficam duráveis em ~150 ms e consultáveis em ~5 s.
# MAGIC
# MAGIC Caso de uso: o **app da Localiza no celular do cliente** (abriu o app, buscou carro, fez check-in digital, desbloqueou o carro) manda cada evento para `eventos_app`.
# MAGIC
# MAGIC | Passo | O que o notebook faz |
# MAGIC |---|---|
# MAGIC | Tabela | cria `eventos_app` (Delta gerenciada) — o Zerobus nunca cria nem altera a tabela |
# MAGIC | Identidade | cria o service principal `localiza-zerobus-produtor` com um segredo OAuth guardado no secret scope `localiza-zerobus` |
# MAGIC | Permissão | `USE CATALOG`, `USE SCHEMA` e `MODIFY` + `SELECT` **direto na tabela** |
# MAGIC | Produtor | o SDK Python do Zerobus envia 2.000 eventos (não bloqueia: confirmações chegam em segundo plano) |

# COMMAND ----------

ZB_TABELA, ZB_ESCOPO, ZB_SP = f"{CAT}.{SCH}.eventos_app", "localiza-zerobus", "localiza-zerobus-produtor"
q(f"""CREATE TABLE IF NOT EXISTS {FQ}.eventos_app (
        evento_id STRING, cliente_id STRING, tipo STRING, agencia_id STRING, placa STRING, plataforma STRING, detalhe STRING, ocorrido_em TIMESTAMP)
      COMMENT 'Eventos do app Localiza (celular do cliente) gravados direto pelo Zerobus Ingest. Dados fictícios.'""")
ZB_OK = False
try:
    sp = next(iter(w.service_principals.list(filter=f'displayName eq "{ZB_SP}"')), None)
    if sp:
        SP_ID, SP_APP_ID = sp.id, sp.application_id
    else:  # identidade só para o produtor, com o direito "workspace access" que o Zerobus exige
        novo = api("POST", "/api/2.0/preview/scim/v2/ServicePrincipals", body={
            "schemas": ["urn:ietf:params:scim:schemas:core:2.0:ServicePrincipal"], "displayName": ZB_SP, "active": True,
            "entitlements": [{"value": "workspace-access"}]})
        SP_ID, SP_APP_ID = novo["id"], novo["applicationId"]
        print("service principal criado:", ZB_SP, SP_APP_ID)
    if ZB_ESCOPO not in [s_.name for s_ in w.secrets.list_scopes()]:
        w.secrets.create_scope(ZB_ESCOPO)
    chaves = [k.key for k in w.secrets.list_secrets(ZB_ESCOPO)]
    if "client_secret" not in chaves or "client_id" not in chaves or dbutils.secrets.get(ZB_ESCOPO, "client_id") != SP_APP_ID:
        segredo = w.service_principal_secrets_proxy.create(service_principal_id=str(SP_ID))
        w.secrets.put_secret(ZB_ESCOPO, "client_id", string_value=SP_APP_ID)
        w.secrets.put_secret(ZB_ESCOPO, "client_secret", string_value=segredo.secret)
        print("segredo OAuth do produtor guardado no secret scope", ZB_ESCOPO)
    for g in (f"GRANT USE CATALOG ON CATALOG `{CAT}` TO `{SP_APP_ID}`", f"GRANT USE SCHEMA ON SCHEMA {FQ} TO `{SP_APP_ID}`",
              f"GRANT MODIFY, SELECT ON TABLE {FQ}.eventos_app TO `{SP_APP_ID}`"):  # ALL PRIVILEGES não basta: MODIFY e SELECT direto na tabela
        q(g)
    dominio = "azuredatabricks.net" if "azuredatabricks.net" in HOST else "gcp.databricks.com" if "gcp.databricks.com" in HOST else "cloud.databricks.com"
    ZB_ENDPOINT = f"https://{WS_ID}.zerobus.{w.metastores.summary().region}.{dominio}"
    ZB_OK = True
    print("endpoint do Zerobus:", ZB_ENDPOINT, "· tabela:", ZB_TABELA)
except Exception as e:  # noqa: BLE001
    print("⚠️ Zerobus não configurado (precisa de permissão para criar service principal e secret scope):", str(e)[:300])

# COMMAND ----------

if ZB_OK:
    import random as _rnd
    from zerobus.sdk.shared import AckCallback, StreamConfigurationOptions, TableProperties
    from zerobus.sdk.sync import ZerobusSdk

    ACKS = {"ultimo": -1, "erros": []}

    class Progresso(AckCallback):  # roda numa thread do SDK: só anota o progresso
        def on_ack(self, offset):
            ACKS["ultimo"] = offset

        def on_error(self, offset, mensagem):
            ACKS["erros"].append((offset, mensagem))

    antes = q(f"SELECT count(*) FROM {FQ}.eventos_app").collect()[0][0]
    clientes_ids = le.clientes_base().cliente_id.sample(500, random_state=1).tolist()
    ags_ids, pls = le.agencias().agencia_id.tolist(), le.placas()
    TIPOS = [("app_aberto", 0.30), ("busca_carro", 0.25), ("reserva_iniciada", 0.15), ("checkin_digital", 0.12), ("carro_desbloqueado", 0.10), ("avaliacao_enviada", 0.08)]
    sdk = ZerobusSdk(ZB_ENDPOINT, HOST)
    stream = sdk.create_stream(dbutils.secrets.get(ZB_ESCOPO, "client_id"), dbutils.secrets.get(ZB_ESCOPO, "client_secret"),
                               TableProperties(ZB_TABELA), StreamConfigurationOptions(ack_callback=Progresso()))
    t0, N_EV = time.time(), 2000
    try:
        for i in range(N_EV):
            tipo = _rnd.choices([t for t, _ in TIPOS], [p_ for _, p_ in TIPOS])[0]
            stream.ingest_record_offset({  # JSON com os nomes das colunas; TIMESTAMP vai em microssegundos desde 1970
                "evento_id": f"EV{int(t0)}{i:05d}", "cliente_id": _rnd.choice(clientes_ids), "tipo": tipo, "agencia_id": _rnd.choice(ags_ids),
                "placa": _rnd.choice(pls) if tipo in ("checkin_digital", "carro_desbloqueado") else None,
                "plataforma": _rnd.choice(["iOS", "Android"]), "detalhe": json.dumps({"versao_app": "8.4." + str(_rnd.randint(0, 9))}),
                "ocorrido_em": int((time.time() - _rnd.uniform(0, 5)) * 1_000_000)})
        stream.flush()  # fronteira de durabilidade: espera uma vez até tudo ser confirmado
    finally:
        stream.close()
    t_duravel = time.time() - t0
    for _ in range(30):  # durável não é consultável na hora: ~5 s depois aparece na tabela
        depois = q(f"SELECT count(*) FROM {FQ}.eventos_app").collect()[0][0]
        if depois - antes >= N_EV:
            break
        time.sleep(2)
    print(f"{N_EV} eventos enviados e confirmados em {t_duravel:.1f} s · consultáveis na tabela em {time.time() - t0:.1f} s · "
          f"linhas novas: {depois - antes} · erros: {len(ACKS['erros'])}")
    display(q(f"""SELECT tipo, count(*) eventos, count(DISTINCT cliente_id) clientes, max(ocorrido_em) ultimo
                  FROM {FQ}.eventos_app GROUP BY 1 ORDER BY eventos DESC"""))

# COMMAND ----------

# MAGIC %md
# MAGIC **Já existe um produtor Kafka?** O Zerobus também aceita a **API de produtor Kafka**: basta trocar a configuração, sem broker para manter.
# MAGIC ```
# MAGIC bootstrap.servers = <workspace-id>.zerobus.<região>.cloud.databricks.com:9092
# MAGIC topic             = localiza.engenharia.eventos_app      ← o tópico é o nome da tabela
# MAGIC security.protocol = SASL_SSL   ·   sasl.mechanism = OAUTHBEARER (token do service principal)
# MAGIC acks = all   ·   enable.idempotence = false   ·   compression.type = none
# MAGIC ```
# MAGIC Use Zerobus quando o destino é o lakehouse; mantenha o Kafka quando vários sistemas consomem o mesmo fluxo (Parte 11).
