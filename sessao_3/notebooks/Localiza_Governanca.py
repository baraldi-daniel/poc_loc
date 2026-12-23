# Databricks notebook source
# MAGIC %md
# MAGIC # Localiza · Governança de dados com Unity Catalog
# MAGIC Um exemplo simples para cada tema, sobre os **dados da Sessão 1** (agências, clientes, reservas e contratos de locação).
# MAGIC As tabelas da Sessão 1 **não são alteradas**: o notebook copia as quatro para o schema de governança e aplica tudo nas cópias.
# MAGIC
# MAGIC | Parte | Tema | Exemplo | Onde aparece |
# MAGIC |---|---|---|---|
# MAGIC | 1 | **Catálogo de dados** | dono, descrições de tabela e coluna, chaves primárias e estrangeiras | Catalog |
# MAGIC | 2 | **Linhagem de dados** | cópias vindas da Sessão 1 e a view `vw_receita_regional`: linhagem automática de tabela e coluna | Catalog → Lineage |
# MAGIC | 3 | **Indicadores de uso** | tabelas mais usadas do catálogo, por quantos usuários e quando | Catalog → Insights |
# MAGIC | 4 | **Rastreabilidade (logs)** | quem fez o quê no catálogo (auditoria) e o histórico de alterações da tabela | system.access.audit |
# MAGIC | 5 | **Mecanismo de pesquisa** | busca por nome, descrição e tag em tabelas e colunas | barra de pesquisa / SQL |
# MAGIC | 6 | **TAGs governadas** | tag `localiza_sensibilidade` com valores permitidos, aplicada em tabelas e colunas + certificação | Catalog → Tags |
# MAGIC | 7 | **Data Classification** | a chave que liga a classificação automática de dados pessoais no catálogo | Catalog → Details |
# MAGIC | 8 | **CLS** (segurança por coluna) | máscara de documento (CPF/CNPJ) e e-mail | Catalog → coluna |
# MAGIC | 9 | **RLS** (segurança por linha) | cada usuário vê só os clientes da sua região | Catalog → tabela |
# MAGIC | 10 | **Data Quality no pipeline** | pipeline declarativo com *expectations* sobre os contratos | Jobs & Pipelines |
# MAGIC | 11 | **DQX** | regras escritas à mão (sem IA, com quarentena) e regras geradas por **GenAI** a partir de um texto em português | Catalog |
# MAGIC | 12 | **Lakehouse Monitoring** | perfil dos dados: completude, nulos, distintos, mínimo e máximo por coluna, com dashboard | Catalog → Quality |
# MAGIC
# MAGIC **Como usar:** rode a **Sessão 1** antes, ajuste os parâmetros e clique em **Run all**. Pode rodar quantas vezes quiser: nada é duplicado.
# MAGIC Se o Python reiniciar no meio (ou você abrir o notebook de novo), rode a **Parte 0** antes de continuar de qualquer parte.

# COMMAND ----------

# MAGIC %md ## Parte 0 · Parâmetros

# COMMAND ----------

# MAGIC %pip install -q "databricks-labs-dqx[llm]>=0.17" "databricks-sdk>=0.81"
# MAGIC %restart_python

# COMMAND ----------

dbutils.widgets.text("catalogo_origem", "localiza", "01. Catálogo da Sessão 1")
dbutils.widgets.text("schema_origem", "locacao", "02. Schema da Sessão 1")
dbutils.widgets.text("catalogo", "", "03. Catálogo de destino (vazio = o mesmo da Sessão 1)")
dbutils.widgets.text("schema", "governanca", "04. Schema de destino")
dbutils.widgets.text("grupo_acesso_total", "localiza_dados_sensiveis", "05. Grupo que vê dados pessoais e todas as regiões")
dbutils.widgets.dropdown("regiao_usuario", "Sudeste", ["Sudeste", "Sul", "Nordeste", "Centro-Oeste", "Norte"], "06. Sua região (RLS)")
dbutils.widgets.text("tag_sensibilidade", "localiza_sensibilidade", "07. Tag governada de sensibilidade")
dbutils.widgets.dropdown("classificacao", "sim", ["sim", "nao"], "08. Ligar o Data Classification no catálogo")
dbutils.widgets.text("termo_pesquisa", "cliente", "09. Termo da pesquisa")
dbutils.widgets.text("modelo_dqx", "databricks-claude-sonnet-4-6", "10. Modelo do DQX com GenAI")
dbutils.widgets.dropdown("recomecar", "nao", ["nao", "sim"], "11. Recomeçar do zero (apaga o schema de destino)")

g = lambda k: dbutils.widgets.get(k).strip()  # noqa: E731
CAT_O, SCH_O = g("catalogo_origem"), g("schema_origem")
ORIGEM, CAT, SCH = f"{CAT_O}.{SCH_O}", g("catalogo") or CAT_O, g("schema")
GRUPO, REGIAO, TAG = g("grupo_acesso_total"), g("regiao_usuario"), g("tag_sensibilidade")
CLASSIFICAR, TERMO = g("classificacao") == "sim", g("termo_pesquisa").lower().replace("'", "")
MODELO_DQX = g("modelo_dqx")  # o DQX chama o modelo com temperature=0: use um modelo que aceite o parâmetro
RECOMECAR = g("recomecar") == "sim"
FQ, FQN = f"`{CAT}`.`{SCH}`", f"{CAT}.{SCH}"
FQO = f"`{CAT_O}`.`{SCH_O}`"
TABELAS = ["agencias", "clientes", "reservas", "contratos_locacao"]  # da Sessão 1
PIPELINE_NOME = f"localiza · qualidade dos contratos ({FQN})"
assert ORIGEM.lower() != FQN.lower(), "O destino precisa ser outro schema: as tabelas da Sessão 1 não são alteradas."

import io, json, time
import pandas as pd
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError
from databricks.sdk.service.workspace import ImportFormat

w = WorkspaceClient()
HOST, WS_ID, EU = w.config.host.rstrip("/"), w.get_workspace_id(), w.current_user.me().user_name
PASTA = f"/Users/{EU}/.localiza_governanca"  # arquivo do pipeline e do monitor (fora do repositório)
q = spark.sql


def api(method, path, body=None, query=None, ok=()):
    """REST no workspace; devolve None quando o erro contém um dos textos de `ok`."""
    try:
        return w.api_client.do(method, path, body=body, query=query) or {}
    except DatabricksError as e:
        msg = f"{getattr(e, 'error_code', '')} {e}".lower().replace("_", " ")
        if any(k.lower().replace("_", " ") in msg for k in ok):
            return None
        raise


def link(caminho, texto):
    displayHTML(f'<a href="{HOST}{caminho}{"&" if "?" in caminho else "?"}o={WS_ID}" target="_blank">{texto} ↗</a>')


def tentar(sql, ignorar=("already exists", "already_exists")):
    """Roda um SQL que pode já ter sido aplicado numa execução anterior."""
    try:
        q(sql)
    except Exception as e:  # noqa: BLE001
        if not any(k in str(e).lower() for k in ignorar):
            raise


def pipeline_id():
    return next((p.pipeline_id for p in w.pipelines.list_pipelines(filter=f"name LIKE '{PIPELINE_NOME}'") if p.name == PIPELINE_NOME), None)


faltando = [t for t in TABELAS if not spark.catalog.tableExists(f"{ORIGEM}.{t}")]
assert not faltando, f"Não achei {', '.join(faltando)} em {ORIGEM}: rode a Sessão 1 ou ajuste os widgets 01 e 02."
print(f"Sessão 1={ORIGEM} → destino={FQN} · usuário={EU} · grupo com acesso total={GRUPO} · sua região={REGIAO}")

# COMMAND ----------

# Recomeçar do zero (opcional): apaga o monitor, o pipeline e o schema de destino (a Sessão 1, a tag governada e o Data Classification continuam)
if RECOMECAR:
    if spark.catalog.tableExists(f"{FQN}.contratos_locacao"):
        api("DELETE", f"/api/data-quality/v1/monitors/table/{w.tables.get(f'{FQN}.contratos_locacao').table_id}", ok=("not found", "does not exist", "cannot find"))
    if pipeline_id():
        w.pipelines.delete(pipeline_id()); print("pipeline apagado")
    q(f"DROP SCHEMA IF EXISTS {FQ} CASCADE"); print("schema apagado:", FQN)

def colunas(t):
    return [(c.name, c.dataType.simpleString()) for c in spark.table(t).schema]


# cópias de outra versão (colunas diferentes da Sessão 1) são refeitas
if any(spark.catalog.tableExists(f"{FQN}.{t}") and colunas(f"{FQN}.{t}") != colunas(f"{ORIGEM}.{t}") for t in TABELAS):
    if spark.catalog.tableExists(f"{FQN}.contratos_locacao"):
        api("DELETE", f"/api/data-quality/v1/monitors/table/{w.tables.get(f'{FQN}.contratos_locacao').table_id}", ok=("not found", "does not exist", "cannot find"))
    for t in reversed(TABELAS):
        q(f"DROP TABLE IF EXISTS {FQ}.`{t}`")
    print("cópias antigas com colunas diferentes da Sessão 1 foram apagadas e serão refeitas")

q(f"CREATE SCHEMA IF NOT EXISTS {FQ} COMMENT 'Localiza · governança de dados: cópias das tabelas da Sessão 1 com descrições, tags, máscaras, filtros e qualidade.'")
for t in TABELAS:  # cópia feita uma vez só: máscaras, filtros e tags ficam guardados entre execuções
    if not spark.catalog.tableExists(f"{FQN}.{t}"):
        q(f"CREATE TABLE {FQ}.`{t}` AS SELECT * FROM {FQO}.`{t}`")
    print(f"{t:<18} {spark.table(f'{FQN}.{t}').count():>8,} linhas visíveis para você (cópia de {ORIGEM}.{t}; em clientes vale o filtro por linha da Parte 9)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 1 · Catálogo de dados
# MAGIC Cada tabela tem **dono**, **descrição** de tabela e de coluna e **chaves** (primária e estrangeira). É isso que aparece no Catalog Explorer e que o Genie e a busca usam para entender os dados.

# COMMAND ----------

DESCRICOES = {
    "agencias": ("Cadastro das agências de locação (cidade, UF, região e tipo).",
                 {"agencia_id": "Código da agência.", "regiao": "Região do Brasil da agência.", "tipo": "Tipo de agência (aeroporto, bairro…)."}),
    "clientes": ("Cadastro de clientes PF e PJ. Contém dados pessoais (LGPD): nome, documento e e-mail.",
                 {"cliente_id": "Código do cliente.", "documento": "CPF (pessoa física) ou CNPJ (pessoa jurídica) — dado pessoal.",
                  "email": "E-mail do cliente — dado pessoal.", "uf": "UF do cliente (usada no filtro por linha).", "segmento": "Segmento comercial do cliente."}),
    "reservas": ("Reservas de carros: uma linha por reserva, com canal, grupo do carro, datas e status.",
                 {"reserva_id": "Código da reserva.", "cliente_id": "Cliente que reservou.", "canal": "Canal de venda da reserva.", "status": "Situação da reserva."}),
    "contratos_locacao": ("Contratos de locação: uma linha por locação realizada, com período, km e valores.",
                          {"contrato_id": "Código do contrato.", "receita_total": "Diárias + proteções + extras − desconto, em R$.", "km_rodados": "Quilômetros rodados na locação."}),
}
for tab, (desc, cols) in DESCRICOES.items():
    q(f"COMMENT ON TABLE {FQ}.`{tab}` IS '{desc}'")
    for c, d in cols.items():
        q(f"ALTER TABLE {FQ}.`{tab}` ALTER COLUMN `{c}` COMMENT '{d}'")

for tab, pk in (("agencias", "agencia_id"), ("clientes", "cliente_id"), ("reservas", "reserva_id"), ("contratos_locacao", "contrato_id")):
    q(f"ALTER TABLE {FQ}.`{tab}` ALTER COLUMN `{pk}` SET NOT NULL")
    tentar(f"ALTER TABLE {FQ}.`{tab}` ADD CONSTRAINT pk_{tab} PRIMARY KEY (`{pk}`)")
for nome, tab, col, ref in (("fk_reservas_clientes", "reservas", "cliente_id", "clientes"), ("fk_contratos_clientes", "contratos_locacao", "cliente_id", "clientes"),
                            ("fk_contratos_reservas", "contratos_locacao", "reserva_id", "reservas"), ("fk_contratos_agencias", "contratos_locacao", "agencia_retirada", "agencias")):
    tentar(f"ALTER TABLE {FQ}.`{tab}` ADD CONSTRAINT {nome} FOREIGN KEY (`{col}`) REFERENCES {FQ}.`{ref}`")

display(q(f"""SELECT t.table_name AS tabela, t.table_owner AS dono, t.comment AS descricao,
                     (SELECT count(*) FROM `{CAT}`.information_schema.columns c WHERE c.table_schema = t.table_schema AND c.table_name = t.table_name) AS colunas
              FROM `{CAT}`.information_schema.tables t
              WHERE t.table_schema = '{SCH}' AND t.table_type <> 'VIEW' AND t.table_name IN ({", ".join(f"'{x}'" for x in TABELAS)}) ORDER BY 1"""))
display(q(f"""SELECT table_name AS tabela, constraint_name AS chave, constraint_type AS tipo
              FROM `{CAT}`.information_schema.table_constraints WHERE table_schema = '{SCH}' ORDER BY 1, 3 DESC"""))
link(f"/explore/data/{CAT}/{SCH}", f"Abrir {FQN} no Catalog Explorer")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 2 · Linhagem de dados
# MAGIC O Unity Catalog registra a linhagem **sozinho**, de tabela e de coluna, para qualquer leitura e escrita (notebook, Job, SQL, pipeline, dashboard).
# MAGIC Aqui: as cópias vêm das tabelas da Sessão 1, e a view `vw_receita_regional` junta contratos e agências. Tudo aparece na aba **Lineage** e em `system.access.table_lineage`.

# COMMAND ----------

q(f"""CREATE OR REPLACE VIEW {FQ}.vw_receita_regional
COMMENT 'Receita mensal por região da agência de retirada.' AS
SELECT ag.regiao, DATE_TRUNC('MONTH', c.data_retirada) AS mes, COUNT(*) AS locacoes, ROUND(SUM(c.receita_total), 2) AS receita
FROM {FQ}.contratos_locacao c JOIN {FQ}.agencias ag ON c.agencia_retirada = ag.agencia_id
GROUP BY ALL""")
q(f"SELECT * FROM {FQ}.vw_receita_regional LIMIT 1").collect()  # uma leitura também entra na linhagem

for _ in range(12):  # a linhagem é registrada alguns segundos depois da consulta
    lin = api("GET", "/api/2.0/lineage-tracking/table-lineage", query={"table_name": f"{FQN}.vw_receita_regional", "include_entity_lineage": "true"}, ok=("not found",)) or {}
    if any("tableInfo" in u for u in lin.get("upstreams", [])):
        break
    time.sleep(10)
print("de onde vem vw_receita_regional:", sorted({"{catalog_name}.{schema_name}.{name}".format(**u["tableInfo"]) for u in lin.get("upstreams", []) if "tableInfo" in u}))
display(q(f"""SELECT source_table_full_name AS origem, target_table_full_name AS destino, entity_type AS feito_por, created_by AS usuario, max(event_time) AS ultima_vez
              FROM system.access.table_lineage
              WHERE event_date >= current_date() - 7 AND target_table_catalog = '{CAT}' AND target_table_schema = '{SCH}'
              GROUP BY ALL ORDER BY ultima_vez DESC LIMIT 20"""))
print("(a system table recebe os eventos com alguns minutos de atraso; a aba Lineage mostra na hora)")
link(f"/explore/data/{CAT}/{SCH}/vw_receita_regional?activeTab=lineage", "Ver a linhagem no Catalog Explorer")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 3 · Indicadores de uso
# MAGIC Quais tabelas do catálogo são mais usadas, por quantas pessoas e quando foi o último uso — a partir das system tables (o Catalog Explorer mostra o mesmo na aba **Insights**).

# COMMAND ----------

display(q(f"""SELECT source_table_full_name AS tabela, count(*) AS leituras, count(DISTINCT created_by) AS usuarios,
                     count(DISTINCT entity_type) AS tipos_de_uso, max(event_time) AS ultimo_uso
              FROM system.access.table_lineage
              WHERE event_date >= current_date() - 30 AND source_table_catalog = '{CAT}' AND source_table_full_name IS NOT NULL
              GROUP BY 1 ORDER BY leituras DESC LIMIT 15"""))
link(f"/explore/data/{ORIGEM.replace('.', '/')}/contratos_locacao?activeTab=insights", f"Insights da tabela {ORIGEM}.contratos_locacao")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 4 · Rastreabilidade (logs)
# MAGIC **Auditoria**: toda ação no Unity Catalog (criar, ler, alterar permissão, aplicar máscara…) fica em `system.access.audit`, com usuário, hora e resultado — abaixo, quem fez o quê no catálogo nos últimos 7 dias.
# MAGIC **Histórico da tabela**: cada alteração numa tabela Delta tem versão, autor e operação (`DESCRIBE HISTORY`).

# COMMAND ----------

display(q(f"""SELECT user_identity.email AS usuario, action_name AS acao, count(*) AS vezes, max(event_time) AS ultima_vez,
                     count(DISTINCT coalesce(request_params['full_name_arg'], request_params['name_arg'], request_params['table_full_name'])) AS objetos,
                     max_by(coalesce(request_params['full_name_arg'], request_params['name_arg'], request_params['table_full_name']), event_time) AS ultimo_objeto
              FROM system.access.audit
              WHERE event_date >= current_date() - 7 AND service_name = 'unityCatalog'
                AND (request_params['full_name_arg'] LIKE '{CAT}.%' OR request_params['name_arg'] = '{CAT}' OR request_params['table_full_name'] LIKE '{CAT}.%')
                AND action_name NOT IN ('metadataAndPermissionsSnapshot', 'getCatalog', 'getSchema', 'getInformationSchema')
              GROUP BY 1, 2 ORDER BY ultima_vez DESC LIMIT 25"""))
print("(a auditoria chega à system table com cerca de 15 minutos de atraso: as ações de agora aparecem na próxima execução)")
display(q(f"DESCRIBE HISTORY {FQ}.clientes").select("version", "timestamp", "userName", "operation", "operationParameters").limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 5 · Mecanismo de pesquisa
# MAGIC Na **barra de pesquisa** do workspace dá para buscar tabelas por nome, descrição, tag ou em linguagem natural. Abaixo, a mesma ideia em SQL sobre o
# MAGIC `information_schema`: o termo do widget **09** é procurado nos nomes, descrições e tags de tabelas e colunas do catálogo.

# COMMAND ----------

display(q(f"""
SELECT 'tabela' AS tipo, table_schema AS schema, table_name AS tabela, NULL AS coluna, comment AS detalhe FROM `{CAT}`.information_schema.tables
 WHERE table_schema <> 'information_schema' AND table_name NOT LIKE '\\_\\_%' AND (lower(table_name) LIKE '%{TERMO}%' OR lower(comment) LIKE '%{TERMO}%')
UNION ALL
SELECT 'coluna', table_schema, table_name, column_name, comment FROM `{CAT}`.information_schema.columns
 WHERE table_schema <> 'information_schema' AND table_name NOT LIKE '\\_\\_%' AND (lower(column_name) LIKE '%{TERMO}%' OR lower(comment) LIKE '%{TERMO}%')
UNION ALL
SELECT 'tag', schema_name, table_name, column_name, concat(tag_name, ' = ', tag_value) FROM `{CAT}`.information_schema.column_tags
 WHERE lower(tag_name) LIKE '%{TERMO}%' OR lower(tag_value) LIKE '%{TERMO}%'
ORDER BY 1 DESC, 2, 3 LIMIT 50"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 6 · TAGs governadas
# MAGIC Uma **tag governada** tem chave e **valores permitidos** definidos pela governança (ninguém escreve "Confidencial", "confid." e "sigiloso" para a mesma coisa)
# MAGIC e permissão de quem pode aplicá-la. Aqui: `localiza_sensibilidade` = público, interno, confidencial ou restrito — e a certificação oficial da tabela de contratos.

# COMMAND ----------

VALORES = ["publico", "interno", "confidencial", "restrito"]
politica = api("GET", f"/api/2.1/tag-policies/{TAG}", ok=("not found", "does not exist"))
try:
    if politica is None:
        api("POST", "/api/2.1/tag-policies", body={"tag_key": TAG, "description": "Sensibilidade do dado na Localiza (LGPD).", "values": [{"name": v} for v in VALORES]})
        print("tag governada criada:", TAG, VALORES)
    elif sorted(v["name"] for v in politica.get("values", [])) != sorted(VALORES):
        api("PATCH", f"/api/2.1/tag-policies/{TAG}", query={"update_mask": "values"}, body={"tag_key": TAG, "values": [{"name": v} for v in VALORES]})
        print("tag governada atualizada:", TAG, VALORES)
    else:
        print("tag governada já existe:", TAG, VALORES)
except DatabricksError as e:  # criar tag governada exige permissão na conta; sem ela, a tag é aplicada como tag comum
    print("⚠️ não consegui criar a tag governada (peça a um admin da conta):", str(e)[:200])

for tab, valor in (("agencias", "publico"), ("reservas", "interno"), ("contratos_locacao", "interno"), ("clientes", "confidencial")):
    q(f"ALTER TABLE {FQ}.`{tab}` SET TAGS ('{TAG}' = '{valor}')")
for c in ("nome", "documento", "email"):
    q(f"ALTER TABLE {FQ}.clientes ALTER COLUMN `{c}` SET TAGS ('{TAG}' = 'restrito')")
try:
    q(f"ALTER TABLE {FQ}.contratos_locacao SET TAGS ('system.certification_status' = 'certified')")
    print("tabela contratos_locacao certificada")
except Exception as e:  # noqa: BLE001
    print("⚠️ certificação não aplicada:", str(e)[:150])

display(q(f"""SELECT table_name AS tabela, NULL AS coluna, tag_name AS tag, tag_value AS valor FROM `{CAT}`.information_schema.table_tags WHERE schema_name = '{SCH}'
              UNION ALL
              SELECT table_name, column_name, tag_name, tag_value FROM `{CAT}`.information_schema.column_tags WHERE schema_name = '{SCH}'
              ORDER BY 1, 2 NULLS FIRST"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 7 · Data Classification
# MAGIC A **chave** do Data Classification (Catalog → catálogo → **Details** → *Data Classification* → **Enable**) faz o Databricks varrer as tabelas com IA,
# MAGIC achar dados pessoais (CPF, CNPJ, e-mail, telefone, nome, endereço…) e aplicar as tags `class.*` sozinho. Aqui ela é ligada **só para o schema de governança**.
# MAGIC A primeira varredura leva até 24 h; depois, tabelas e colunas novas são classificadas automaticamente. Os resultados ficam em `system.data_classification.results`
# MAGIC (por padrão só admins da conta enxergam) e na tela *Data Classification* do catálogo.

# COMMAND ----------

if CLASSIFICAR:
    try:
        cfg = api("GET", f"/api/data-classification/v1/catalogs/{CAT}/config", ok=("not found",))
        if cfg is None:
            cfg = api("POST", f"/api/data-classification/v1/catalogs/{CAT}/config", body={"name": f"catalogs/{CAT}/config", "included_schemas": {"names": [SCH]}})
            print("Data Classification ligado no catálogo", CAT, "para o schema", SCH)
        elif "included_schemas" in cfg and SCH not in cfg["included_schemas"].get("names", []):
            nomes = cfg["included_schemas"]["names"] + [SCH]
            cfg = api("PATCH", f"/api/data-classification/v1/catalogs/{CAT}/config", query={"update_mask": "included_schemas"},
                      body={"name": f"catalogs/{CAT}/config", "included_schemas": {"names": nomes}})
            print("schema", SCH, "incluído no Data Classification de", CAT)
        else:
            print("Data Classification já está ligado:", json.dumps({k: v for k, v in cfg.items() if k != "name"}, ensure_ascii=False))
    except DatabricksError as e:  # exige ser dono do catálogo (ou MANAGE) e workspace com serverless
        print("⚠️ não consegui ligar o Data Classification:", str(e)[:200])
try:
    display(q(f"SELECT * FROM system.data_classification.results WHERE catalog_name = '{CAT}' AND schema_name = '{SCH}' LIMIT 50"))
except Exception as e:  # noqa: BLE001
    print("resultados ainda não disponíveis (a varredura leva até 24 h, e a system table é só para admins da conta):", str(e).split("\n")[0][:150])
display(q(f"SELECT table_name, column_name, tag_name FROM `{CAT}`.information_schema.column_tags WHERE schema_name = '{SCH}' AND tag_name LIKE 'class.%'"))
link(f"/explore/data/{CAT}?activeTab=details", f"Ver o Data Classification do catálogo {CAT}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 8 · CLS: segurança por coluna (máscara)
# MAGIC Uma função decide o que cada pessoa vê. Quem é do grupo do widget **05** vê o documento (CPF/CNPJ) e o e-mail; os demais veem mascarado.
# MAGIC A regra vale em qualquer lugar (SQL, notebook, dashboard, Genie, app), sem criar cópias ou views.

# COMMAND ----------

q(f"""CREATE OR REPLACE FUNCTION {FQ}.mascara_documento(documento STRING) RETURNS STRING
COMMENT 'CLS: CPF/CNPJ completo só para o grupo {GRUPO}.'
RETURN CASE WHEN is_account_group_member('{GRUPO}') THEN documento
            ELSE concat(repeat('*', greatest(length(documento) - 2, 0)), right(documento, 2)) END""")
q(f"""CREATE OR REPLACE FUNCTION {FQ}.mascara_email(email STRING) RETURNS STRING
COMMENT 'CLS: e-mail completo só para o grupo {GRUPO}.'
RETURN CASE WHEN is_account_group_member('{GRUPO}') THEN email ELSE regexp_replace(email, '^(.).*@', '$1***@') END""")
q(f"ALTER TABLE {FQ}.clientes ALTER COLUMN documento SET MASK {FQ}.mascara_documento")
q(f"ALTER TABLE {FQ}.clientes ALTER COLUMN email SET MASK {FQ}.mascara_email")
print(f"você ({EU}) está no grupo {GRUPO}?", q(f"SELECT is_account_group_member('{GRUPO}')").first()[0])
display(q(f"SELECT cliente_id, tipo_pessoa, nome, documento, email, uf FROM {FQ}.clientes LIMIT 5"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 9 · RLS: segurança por linha (filtro)
# MAGIC Cada usuário vê só os clientes das UFs da sua região, conforme a tabela de acesso `acesso_regional` (a região de cada UF vem do cadastro de agências);
# MAGIC o grupo do widget **05** vê todas. Para dar acesso a outra pessoa, basta inserir uma linha em `acesso_regional` — sem mexer na tabela de clientes.

# COMMAND ----------

if spark.catalog.tableExists(f"{FQN}.acesso_regional") and [c.name for c in spark.table(f"{FQN}.acesso_regional").schema] != ["usuario", "regiao"]:
    q(f"ALTER TABLE {FQ}.clientes DROP ROW FILTER")
    q(f"DROP TABLE {FQ}.acesso_regional")  # versão antiga da tabela de acesso
q(f"CREATE TABLE IF NOT EXISTS {FQ}.acesso_regional (usuario STRING, regiao STRING) COMMENT 'RLS: quais regiões cada usuário pode ver em clientes.'")
q(f"""MERGE INTO {FQ}.acesso_regional a USING (SELECT '{EU}' AS usuario, '{REGIAO}' AS regiao) n ON a.usuario = n.usuario
      WHEN MATCHED THEN UPDATE SET a.regiao = n.regiao WHEN NOT MATCHED THEN INSERT *""")
q(f"""CREATE OR REPLACE FUNCTION {FQ}.filtro_regiao(p_uf STRING) RETURNS BOOLEAN
COMMENT 'RLS: o grupo {GRUPO} vê tudo; os demais, só as UFs das regiões liberadas em acesso_regional.'
RETURN is_account_group_member('{GRUPO}')
    OR EXISTS (SELECT 1 FROM {FQ}.acesso_regional a JOIN {FQ}.agencias ag ON ag.regiao = a.regiao
               WHERE a.usuario = current_user() AND ag.uf = p_uf)""")
q(f"ALTER TABLE {FQ}.clientes SET ROW FILTER {FQ}.filtro_regiao ON (uf)")
display(q(f"SELECT * FROM {FQ}.acesso_regional"))
display(q(f"SELECT uf, count(*) AS clientes_que_voce_ve FROM {FQ}.clientes GROUP BY 1 ORDER BY 2 DESC"))
print(f"a tabela tem clientes de todas as regiões; você vê só as UFs da região {REGIAO} (troque no widget 06 e rode de novo)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 10 · Data Quality no pipeline de dados
# MAGIC Um **pipeline declarativo** lê os contratos e grava `contratos_validos` com **expectations**: regras que **descartam** a linha ruim ou só **registram** o problema.
# MAGIC O resultado de cada regra (aprovadas × reprovadas) fica no event log e na tela do pipeline.

# COMMAND ----------

CANAIS = [r[0] for r in q(f"SELECT DISTINCT canal FROM {FQ}.reservas WHERE canal IS NOT NULL").collect()]
SQL_PIPELINE = f"""-- Pipeline de qualidade dos contratos (gerado pelo notebook Localiza_Governanca)
CREATE OR REFRESH MATERIALIZED VIEW contratos_validos (
  CONSTRAINT receita_positiva  EXPECT (receita_total > 0)                 ON VIOLATION DROP ROW,
  CONSTRAINT periodo_coerente  EXPECT (data_devolucao >= data_retirada)   ON VIOLATION DROP ROW,
  CONSTRAINT km_plausivel      EXPECT (km_rodados BETWEEN 0 AND 5000),
  CONSTRAINT ate_30_diarias    EXPECT (diarias <= 30),
  CONSTRAINT canal_conhecido   EXPECT (canal IN ({", ".join(f"'{c}'" for c in CANAIS)}))
)
COMMENT 'Contratos aprovados nas regras de qualidade do pipeline (receita zerada ou período invertido são descartados).'
AS SELECT * FROM {FQN}.contratos_locacao
"""
w.workspace.mkdirs(PASTA)
w.workspace.upload(f"{PASTA}/qualidade_contratos.sql", io.BytesIO(SQL_PIPELINE.encode()), format=ImportFormat.AUTO, overwrite=True)
spec = {"name": PIPELINE_NOME, "catalog": CAT, "schema": SCH, "serverless": True, "continuous": False, "development": False, "channel": "CURRENT",
        "libraries": [{"file": {"path": f"/Workspace{PASTA}/qualidade_contratos.sql"}}]}
PIPELINE_ID = pipeline_id()
if PIPELINE_ID:
    api("PUT", f"/api/2.0/pipelines/{PIPELINE_ID}", body={**spec, "id": PIPELINE_ID})
else:
    PIPELINE_ID = api("POST", "/api/2.0/pipelines", body=spec)["pipeline_id"]

upd = None
for _ in range(30):  # espera uma atualização anterior terminar, se houver
    try:
        upd = api("POST", f"/api/2.0/pipelines/{PIPELINE_ID}/updates", body={"full_refresh": False})["update_id"]
        break
    except DatabricksError as e:
        if "active update" not in str(e).lower() and "already running" not in str(e).lower():
            raise
        time.sleep(20)
t0, estado = time.time(), None
while time.time() - t0 < 1800:
    estado = api("GET", f"/api/2.0/pipelines/{PIPELINE_ID}/updates/{upd}")["update"]["state"]
    if estado in ("COMPLETED", "FAILED", "CANCELED"):
        break
    time.sleep(15)
print(f"pipeline {PIPELINE_ID} · atualização {estado} em {int(time.time() - t0)} s")
link(f"/pipelines/{PIPELINE_ID}/updates/{upd}", "Abrir o pipeline (grafo e qualidade)")
assert estado == "COMPLETED", "o pipeline falhou: abra o link acima para ver o erro"

display(q(f"""
WITH ev AS (
  SELECT explode(from_json(details:flow_progress.data_quality.expectations,
         'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) AS e
  FROM event_log('{PIPELINE_ID}') WHERE event_type = 'flow_progress' AND origin.update_id = '{upd}'
    AND details:flow_progress.data_quality.expectations IS NOT NULL)
SELECT e.name AS regra, sum(e.passed_records) AS aprovadas, sum(e.failed_records) AS reprovadas,
       round(100 * sum(e.failed_records) / nullif(sum(e.passed_records) + sum(e.failed_records), 0), 2) AS pct_reprovado
FROM ev GROUP BY ALL ORDER BY reprovadas DESC"""))
print("contratos_locacao:", spark.table(f"{FQN}.contratos_locacao").count(), "→ contratos_validos:", spark.table(f"{FQN}.contratos_validos").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 11 · DQX (Databricks Labs)
# MAGIC Regras de qualidade de **negócio**, aplicadas em qualquer DataFrame ou tabela, separando as linhas boas de uma **quarentena** com o motivo de cada problema.
# MAGIC
# MAGIC | | Como as regras surgem | IA? |
# MAGIC |---|---|---|
# MAGIC | 11.1 | escritas à mão (YAML/JSON), com criticidade *error* (vai para a quarentena) ou *warn* (só sinaliza) — nas reservas | não |
# MAGIC | 11.2 | descritas **em português** e geradas por um **LLM**, que lê o schema da tabela — nos contratos | **sim** |

# COMMAND ----------

# 11.1 · DQX sem IA: regras escritas à mão + quarentena
try:
    from databricks.labs.dqx.engine import DQEngine
except ImportError:
    raise ImportError("DQX não instalado: rode a célula do %pip da Parte 0 e depois a Parte 0.")
from pyspark.sql import functions as F

STATUS = [r[0] for r in q(f"SELECT DISTINCT status FROM {FQ}.reservas WHERE status IS NOT NULL").collect()]
REGRAS = [
    {"name": "cliente_obrigatorio", "criticality": "error", "check": {"function": "is_not_null", "arguments": {"column": "cliente_id"}}},
    {"name": "reserva_sem_duplicidade", "criticality": "error", "check": {"function": "is_unique", "arguments": {"columns": ["reserva_id"]}}},
    # no DQX, os valores de is_in_list são expressões: texto vai entre aspas simples
    {"name": "canal_conhecido", "criticality": "error", "check": {"function": "is_in_list", "arguments": {"column": "canal", "allowed": [f"'{c}'" for c in CANAIS]}}},
    {"name": "status_conhecido", "criticality": "error", "check": {"function": "is_in_list", "arguments": {"column": "status", "allowed": [f"'{s}'" for s in STATUS]}}},
    {"name": "retirada_depois_da_reserva", "criticality": "error",
     "check": {"function": "sql_expression", "arguments": {"expression": "data_retirada_prevista >= data_reserva", "msg": "retirada prevista antes da data da reserva"}}},
    {"name": "reserva_longa", "criticality": "warn", "check": {"function": "is_in_range", "arguments": {"column": "dias_previstos", "min_limit": 1, "max_limit": 21}}},
]
dq = DQEngine(w, spark)
assert not dq.validate_checks(REGRAS).has_errors, dq.validate_checks(REGRAS)
validas, quarentena = dq.apply_checks_by_metadata_and_split(spark.table(f"{FQN}.reservas"), REGRAS)
validas.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQN}.reservas_dqx_validas")
quarentena.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{FQN}.reservas_dqx_quarentena")
q(f"COMMENT ON TABLE {FQ}.reservas_dqx_quarentena IS 'Reservas reprovadas (error) ou sinalizadas (warn) pelo DQX, com o motivo em _errors e _warnings.'")
qt = spark.table(f"{FQN}.reservas_dqx_quarentena")
print("válidas:", spark.table(f"{FQN}.reservas_dqx_validas").count(), "· na quarentena:", qt.count(), "(com erro:", qt.where(F.size("_errors") > 0).count(), ")")
display(qt.select(F.explode(F.concat(F.coalesce("_errors", F.array()), F.coalesce("_warnings", F.array()))).alias("r"))
          .groupBy(F.col("r.name").alias("regra")).count().orderBy(F.desc("count")))
display(qt.select("reserva_id", "cliente_id", "canal", "status", "dias_previstos", "_errors", "_warnings").limit(5))

# COMMAND ----------

# 11.2 · DQX com GenAI: as regras são descritas em português e o LLM gera as checagens no formato do DQX
PEDIDO = ("Contratos de locação de carros. contrato_id é obrigatório e único; reserva_id e cliente_id são obrigatórios; "
          "diarias vai de 1 a 30; km_rodados não pode ser negativo e não passa de 5000; receita_total deve ser maior que zero; "
          "valor_desconto não pode ser maior que valor_diarias; data_devolucao não pode ser anterior a data_retirada.")
try:
    from databricks.labs.dqx.config import InputConfig, LLMModelConfig
    from databricks.labs.dqx.profiler.generator import DQGenerator

    t0 = time.time()
    gerador = DQGenerator(w, spark, llm_model_config=LLMModelConfig(model_name=f"databricks/{MODELO_DQX}", max_tokens=4000))
    REGRAS_IA = gerador.generate_dq_rules_ai_assisted(user_input=PEDIDO, input_config=InputConfig(location=f"{FQN}.contratos_locacao"))
    print(f"pedido: {PEDIDO}\n\n{len(REGRAS_IA)} regras geradas por {MODELO_DQX} em {time.time() - t0:.0f} s")
    display(pd.DataFrame([{"criticidade": r.get("criticality"), "funcao": r["check"]["function"],
                           "argumentos": json.dumps(r["check"].get("arguments", {}), ensure_ascii=False, default=str)} for r in REGRAS_IA]))
    resultado = dq.apply_checks_by_metadata(spark.table(f"{FQN}.contratos_locacao"), REGRAS_IA)
    display(resultado.select(F.explode(F.concat(F.coalesce("_errors", F.array()), F.coalesce("_warnings", F.array()))).alias("r"))
                     .groupBy(F.col("r.name").alias("regra_gerada_pela_ia")).count().orderBy(F.desc("count")))
    print("linhas checadas:", resultado.count(), "(regras sem nenhuma linha reprovada não aparecem na contagem)")
except Exception as e:  # noqa: BLE001
    print("⚠️ DQX com GenAI não rodou (o modelo precisa existir no workspace e aceitar temperature):", str(e)[:400])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 12 · Lakehouse Monitoring (perfil dos dados)
# MAGIC Um **monitor** em `contratos_locacao` calcula, a cada atualização, o perfil de cada coluna: **completude** (% preenchido), **nulos**, **distintos**, **mínimo e máximo**,
# MAGIC também fatiado por canal. Gera a tabela `contratos_locacao_profile_metrics` e um **dashboard** pronto (aba **Quality** da tabela no Catalog).
# MAGIC A primeira análise leva alguns minutos; a célula espera terminar.

# COMMAND ----------

TAB_MON = f"{FQN}.contratos_locacao"
tid = w.tables.get(TAB_MON).table_id
MON = api("GET", f"/api/data-quality/v1/monitors/table/{tid}", ok=("not found", "does not exist", "cannot find"))
if not MON:
    api("POST", "/api/data-quality/v1/monitors", body={"object_type": "table", "object_id": tid, "data_profiling_config": {
        "output_schema_id": w.schemas.get(FQN).schema_id, "assets_dir": f"/Workspace{PASTA}/monitoramento",
        "snapshot": {}, "slicing_exprs": ["canal"]}})
    print("monitor criado em", TAB_MON, "· a primeira análise começa sozinha")
else:  # monitor já existia: recalcula o perfil com os dados atuais
    api("POST", f"/api/data-quality/v1/monitors/table/{tid}/refreshes", body={"object_type": "table", "object_id": tid},
        ok=("already", "pending", "running", "in progress"))
    print("perfil sendo recalculado em", TAB_MON)

t0, ultimo = time.time(), None
while time.time() - t0 < 1500:  # espera a análise mais recente terminar
    refs = (api("GET", f"/api/data-quality/v1/monitors/table/{tid}/refreshes", ok=("not found", "cannot find", "pending")) or {}).get("refreshes", [])
    ultimo = max(refs, key=lambda r: r.get("start_time_ms", 0), default=None)
    if ultimo and ultimo.get("state", "").split("_")[-1] in ("SUCCESS", "FAILED", "CANCELED"):
        break
    time.sleep(20)
print("análise:", (ultimo or {}).get("state", "ainda não começou"), f"em {int(time.time() - t0)} s")

PERFIL = f"{TAB_MON}_profile_metrics"
if spark.catalog.tableExists(PERFIL):
    display(q(f"""SELECT column_name AS coluna, count AS linhas, num_nulls AS nulos, round(100 - percent_null, 2) AS completude_pct,
                         distinct_count AS distintos, round(percent_distinct, 2) AS distintos_pct, min AS minimo, max AS maximo
                  FROM {PERFIL}
                  WHERE log_type = 'INPUT' AND coalesce(slice_key, '') = '' AND column_name <> ':table'
                  QUALIFY window.start = max(window.start) OVER ()
                  ORDER BY completude_pct, coluna"""))
else:
    print("a tabela de perfil aparece quando a primeira análise terminar: rode esta célula de novo em alguns minutos")
MON = api("GET", f"/api/data-quality/v1/monitors/table/{tid}") or {}
DASH = (MON.get("data_profiling_config") or {}).get("dashboard_id")
link(f"/explore/data/{CAT}/{SCH}/contratos_locacao?activeTab=quality", "Qualidade de contratos_locacao no Catalog")
if DASH:
    link(f"/dashboardsv3/{DASH}", "Dashboard do monitor (completude, nulos, distribuição)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumo

# COMMAND ----------

display(q(f"""SELECT table_name AS objeto, table_type AS tipo, comment AS descricao FROM `{CAT}`.information_schema.tables
              WHERE table_schema = '{SCH}' AND table_name NOT LIKE '\\_\\_%' ORDER BY 2, 1"""))
display(q(f"SELECT routine_name AS funcao, comment AS descricao FROM `{CAT}`.information_schema.routines WHERE routine_schema = '{SCH}' ORDER BY 1"))
link(f"/explore/data/{CAT}/{SCH}", f"Abrir {FQN} no Catalog Explorer")
link(f"/pipelines/{PIPELINE_ID}", "Abrir o pipeline de qualidade")
