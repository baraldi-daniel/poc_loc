"""MCP da Localiza hospedado num Databricks App.

Ferramentas (todas rodam com a identidade de quem chama, via OBO):
- listar_metricas: metric views oficiais com medidas e dimensões
- consultar_metrica: consulta segura a uma metric view (só medidas/dimensões existentes; filtros parametrizados)
- buscar_glossario: definições oficiais (Pages do Unity Ontology) por termo ou sinônimo
- buscar_ontologia: busca governada no Unity Ontology (repassa ao MCP do Genie One)
- perguntar_genie: pergunta em linguagem natural ao agente Genie do domínio

Endpoint: https://<app>/mcp  (streamable HTTP)
"""
import json
import logging
import os
import re
import time
from typing import Optional

from databricks.sdk import WorkspaceClient
from mcp.server.fastmcp import Context, FastMCP
from mcp.server.transport_security import TransportSecuritySettings

log = logging.getLogger("mcp-localiza")
logging.basicConfig(level=logging.INFO)

CAT = os.getenv("LZ_CATALOGO", "localiza")
SCH = os.getenv("LZ_SCHEMA", "locacao")
DOM = os.getenv("LZ_DOMINIO", "Localiza")
WAREHOUSE = os.getenv("LZ_WAREHOUSE_ID", "")
GENIE_ID = os.getenv("LZ_GENIE_SPACE_ID", "")

w = WorkspaceClient()
HOST = w.config.host.rstrip("/")
if not HOST.startswith("http"):
    HOST = "https://" + HOST

mcp = FastMCP(
    "localiza",
    instructions=(f"Ferramentas de dados da {DOM} (aluguel de carros, frota, manutenção, seminovos, gestão de frotas). "
                  "Use buscar_glossario/buscar_ontologia para definições oficiais antes de interpretar um termo; "
                  "use listar_metricas + consultar_metrica para números exatos das métricas oficiais; "
                  "use perguntar_genie para perguntas abertas. Dados pessoais são mascarados (LGPD)."),
    stateless_http=True,
    json_response=True,
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)


# ----------------------------------------------------------------------------- identidade
def _cli(ctx: Optional[Context]):
    """Cliente como o usuário que chamou o MCP (token repassado pelo Databricks Apps)."""
    try:
        req = ctx.request_context.request if ctx else None
        tok = req.headers.get("x-forwarded-access-token") if req else None
        if tok:
            return WorkspaceClient(host=HOST, token=tok, auth_type="pat"), tok
    except Exception as e:  # noqa: BLE001
        log.warning("sem contexto de request: %s", e)
    return w, None


def _sql(cli, query, params=None):
    from databricks.sdk.service.sql import StatementParameterListItem
    ps = [StatementParameterListItem(name=k, value=str(v)) for k, v in (params or {}).items()]
    r = cli.statement_execution.execute_statement(statement=query, warehouse_id=WAREHOUSE, wait_timeout="50s", parameters=ps or None)
    if r.status and str(r.status.state).endswith("FAILED"):
        raise RuntimeError(r.status.error.message if r.status.error else "falha na consulta")
    cols = [c.name for c in r.manifest.schema.columns] if r.manifest else []
    return [dict(zip(cols, row)) for row in (r.result.data_array or [])] if r.result else []


_cache: dict = {}


def _metricas(cli):
    """Lê a definição YAML de cada metric view do schema (medidas e dimensões oficiais)."""
    import yaml
    if "mvs" in _cache and time.time() - _cache["mvs"][0] < 600:
        return _cache["mvs"][1]
    out = {}
    for t in cli.tables.list(catalog_name=CAT, schema_name=SCH):
        if "METRIC" not in str(t.table_type or ""):
            continue
        try:
            y = yaml.safe_load(cli.tables.get(t.full_name).view_definition or "") or {}
        except Exception as e:  # noqa: BLE001
            log.warning("yaml %s: %s", t.name, e)
            y = {}
        out[t.name] = {"descricao": t.comment or "",
                       "medidas": [m["name"] for m in y.get("measures", [])],
                       "dimensoes": [d["name"] for d in y.get("dimensions", [])]}
    _cache["mvs"] = (time.time(), out)
    return out


# ----------------------------------------------------------------------------- ferramentas
@mcp.tool()
def listar_metricas(ctx: Context) -> dict:
    """Lista as metric views oficiais da Localiza com suas medidas e dimensões (use antes de consultar_metrica)."""
    cli, _ = _cli(ctx)
    return {"fonte": f"{CAT}.{SCH}", "metric_views": _metricas(cli)}


@mcp.tool()
def consultar_metrica(ctx: Context, metric_view: str, medidas: list[str], dimensoes: Optional[list[str]] = None,
                      filtros: Optional[dict[str, str]] = None, limite: int = 50) -> dict:
    """Consulta uma metric view oficial.

    metric_view: nome (ex.: mv_frota). medidas: nomes exatos das medidas (ex.: ["Taxa de utilização"]).
    dimensoes: nomes exatos das dimensões para agrupar (ex.: ["Grupo de carro"]).
    filtros: {dimensão: valor} com igualdade (ex.: {"Negócio": "Aluguel de Carros"}). limite: máx. 500 linhas.
    """
    cli, _ = _cli(ctx)
    mvs = _metricas(cli)
    if metric_view not in mvs:
        return {"erro": f"metric view desconhecida: {metric_view}", "disponiveis": list(mvs)}
    mv = mvs[metric_view]
    dimensoes, filtros = dimensoes or [], filtros or {}
    invalidas = [m for m in medidas if m not in mv["medidas"]] + [d for d in dimensoes + list(filtros) if d not in mv["dimensoes"]]
    if invalidas or not medidas:
        return {"erro": f"nomes inválidos: {invalidas or 'informe ao menos uma medida'}", "medidas": mv["medidas"], "dimensoes": mv["dimensoes"]}
    q = lambda n: "`" + n.replace("`", "") + "`"
    sel = [q(d) for d in dimensoes] + [f"MEASURE({q(m)}) AS {q(m)}" for m in medidas]
    where, params = [], {}
    for i, (d, v) in enumerate(filtros.items()):
        where.append(f"{q(d)} = :f{i}")
        params[f"f{i}"] = v
    sql = (f"SELECT {', '.join(sel)} FROM `{CAT}`.`{SCH}`.{q(metric_view)}" + (f" WHERE {' AND '.join(where)}" if where else "")
           + (" GROUP BY ALL" if dimensoes else "") + f" ORDER BY {len(dimensoes) + 1} DESC LIMIT {max(1, min(int(limite), 500))}")
    return {"sql": sql, "linhas": _sql(cli, sql, params)}


@mcp.tool()
def buscar_glossario(ctx: Context, termo: str) -> dict:
    """Busca a definição oficial de um termo de negócio (Pages do domínio Localiza no Unity Ontology), por nome ou sinônimo."""
    cli, _ = _cli(ctx)
    t = f"%{termo.strip().lower()}%"
    rows = _sql(cli, f"""SELECT titulo, descricao, sinonimos, estado, corpo FROM `{CAT}`.`{SCH}`.ontologia_glossario
                         WHERE lower(titulo) LIKE :t OR lower(descricao) LIKE :t OR lower(array_join(sinonimos, ' ')) LIKE :t OR lower(corpo) LIKE :t
                         ORDER BY CASE WHEN lower(titulo) LIKE :t THEN 0 ELSE 1 END, estado DESC LIMIT 5""", {"t": t})
    return {"resultados": rows, "observacao": "estado DRAFT = proposta ainda não aprovada pelo dono do domínio"}


@mcp.tool()
async def buscar_ontologia(ctx: Context, pergunta: str) -> dict:
    """Busca governada no Unity Ontology (Pages + snippets aprendidos), repassando ao MCP do Genie One com a identidade do usuário."""
    from mcp.client.session import ClientSession
    from mcp.client.streamable_http import streamablehttp_client

    cli, tok = _cli(ctx)
    headers = {"Authorization": f"Bearer {tok}"} if tok else w.config.authenticate()
    url = f"{HOST}/ai-gateway/mcp-services/system.ai.genie_one_mcp"
    async with streamablehttp_client(url, headers=headers, timeout=60) as (r, wr, _):
        async with ClientSession(r, wr) as s:
            await s.initialize()
            res = await s.call_tool("ontology_search", {"user_question": pergunta, "search_query": f"{DOM} {pergunta}", "max_results": 8})
            return res.structuredContent or {"texto": " ".join(getattr(c, "text", "") for c in res.content or [])}


@mcp.tool()
def perguntar_genie(ctx: Context, pergunta: str) -> dict:
    """Pergunta em linguagem natural ao agente Genie do domínio Localiza (usa as metric views oficiais). Devolve texto, SQL e linhas."""
    if not GENIE_ID:
        return {"erro": "Genie não configurado"}
    cli, _ = _cli(ctx)
    m = cli.api_client.do("POST", f"/api/2.0/genie/spaces/{GENIE_ID}/start-conversation", body={"content": pergunta})
    conv, mid = m["conversation_id"], m.get("message_id") or m.get("id")
    for _ in range(90):
        msg = cli.api_client.do("GET", f"/api/2.0/genie/spaces/{GENIE_ID}/conversations/{conv}/messages/{mid}")
        if msg.get("status") in ("COMPLETED", "FAILED", "CANCELLED"):
            break
        time.sleep(2)
    out = {"status": msg.get("status"), "texto": "", "sql": None, "colunas": [], "linhas": []}
    for a in msg.get("attachments") or []:
        if a.get("text"):
            out["texto"] += a["text"].get("content", "")
        if a.get("query"):
            out["sql"] = a["query"].get("query")
            r = cli.api_client.do("GET", f"/api/2.0/genie/spaces/{GENIE_ID}/conversations/{conv}/messages/{mid}/attachments/{a['attachment_id']}/query-result")
            sr = r.get("statement_response", {})
            out["colunas"] = [c["name"] for c in sr.get("manifest", {}).get("schema", {}).get("columns", [])]
            out["linhas"] = (sr.get("result", {}).get("data_array") or [])[:100]
    return out


app = mcp.streamable_http_app()
