"""Localiza · Ontologia — app que conversa com o Unity Ontology.

- Painel: domínio, subdomínios, glossário (Pages), metric views e ativos certificados (APIs do Unity Catalog / Ontology).
- Chat: um agente (LLM) usa as ferramentas do servidor MCP do Genie One (ontology_search, ontology_get_asset_info,
  ontology_list_domains, ontology_create_page) e o agente Genie do domínio para responder com números.
Tudo roda com a identidade do usuário (OBO): cada pessoa vê só o que pode ver no Unity Catalog.
"""
import asyncio
import json
import logging
import os
import re
import time
from typing import Optional

from databricks.sdk import WorkspaceClient
from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

log = logging.getLogger("localiza")
logging.basicConfig(level=logging.INFO)

CAT = os.getenv("LZ_CATALOGO", "localiza")
SCH = os.getenv("LZ_SCHEMA", "locacao")
DOM_ID = os.getenv("LZ_DOMINIO_ID", "localiza-demo")
DOM_NOME = os.getenv("LZ_DOMINIO", "Localiza")
GENIE_ID = os.getenv("LZ_GENIE_SPACE_ID", "")
WAREHOUSE = os.getenv("LZ_WAREHOUSE_ID", "")
MODELO = os.getenv("LZ_MODELO", "databricks-claude-sonnet-5-5")

w = WorkspaceClient()
HOST = w.config.host.rstrip("/")
if not HOST.startswith("http"):
    HOST = "https://" + HOST
app = FastAPI(title="Localiza · Ontologia")
BASE = os.path.dirname(os.path.abspath(__file__))
app.mount("/static", StaticFiles(directory=os.path.join(BASE, "static")), name="static")
_cache: dict = {}


# ----------------------------------------------------------------------------- identidade
def _token(req: Optional[Request]):
    return req.headers.get("x-forwarded-access-token") if req else None


def _ws(req: Optional[Request]):
    tok = _token(req)
    if tok:
        return WorkspaceClient(host=HOST, token=tok, auth_type="pat")
    return w


def _headers(req: Optional[Request]):
    tok = _token(req)
    if tok:
        return {"Authorization": f"Bearer {tok}"}
    return w.config.authenticate()


def _usuario(req):
    return req.headers.get("x-forwarded-email") or req.headers.get("x-forwarded-preferred-username") or "app"


# ----------------------------------------------------------------------------- ontologia (REST)
def _get(cli, path, query=None):
    """GET como o usuário; se o token do app não tiver o escopo da API, tenta com o service principal do app."""
    erro = None
    for c in (cli, w) if cli is not w else (w,):
        try:
            return c.api_client.do("GET", path, query=query) or {}
        except Exception as e:  # noqa: BLE001
            erro = e
            log.warning("GET %s falhou (%s): %s", path, "usuario" if c is cli else "app", e)
    return {"_erro": str(erro)[:300]}


def _pages(cli, domain_name):
    out, tok = [], None
    while True:
        qp = {"page_size": 100, "filter": f'domain="{domain_name}"'}
        if tok:
            qp["page_token"] = tok
        r = _get(cli, "/api/2.0/knowledge/pages", qp)
        out += [p for p in r.get("pages", []) if p.get("domain") == domain_name]
        tok = r.get("next_page_token")
        if not tok:
            return out


def _sql(cli, query):
    if not WAREHOUSE:
        return []
    r = cli.statement_execution.execute_statement(statement=query, warehouse_id=WAREHOUSE, wait_timeout="30s")
    if not r.result or not r.result.data_array:
        return []
    cols = [c.name for c in r.manifest.schema.columns]
    return [dict(zip(cols, row)) for row in r.result.data_array]


@app.get("/api/ontologia")
def ontologia(request: Request):
    chave = ("ont", _usuario(request))
    if chave in _cache and time.time() - _cache[chave][0] < 120:
        return _cache[chave][1]
    cli = _ws(request)
    erro = None
    dom, subs = {"display_name": DOM_NOME, "description": ""}, []
    try:  # domínios vêm do MCP (roda como o usuário)
        doms = (mcp_chamar(request, "ontology_list_domains", {"page_size": 1000}) or {}).get("domains", [])
        dom = next((d for d in doms if d.get("name") == f"domains/{DOM_ID}"), dom)
        subs = [d for d in doms if (d.get("name") or "").startswith(f"domains/{DOM_ID}-")]
    except Exception as e:  # noqa: BLE001
        erro = f"MCP: {str(e)[:200]}"
    pages, tags, mvs = [], [], []
    try:
        pages = [{"id": r["name"], "titulo": r["titulo"], "descricao": r["descricao"] or "",
                  "sinonimos": json.loads(r["sinonimos"]) if isinstance(r["sinonimos"], str) else (r["sinonimos"] or []),
                  "estado": r["estado"]} for r in _sql(cli, f"SELECT * FROM `{CAT}`.`{SCH}`.ontologia_glossario")]
    except Exception as e:  # noqa: BLE001
        log.warning("glossário: %s", e)
    try:
        for t in cli.tables.list(catalog_name=CAT, schema_name=SCH):
            if "METRIC" in str(t.table_type or ""):
                mvs.append({"nome": t.name, "comentario": t.comment or ""})
        tags = _sql(cli, f"SELECT table_name, tag_name, tag_value FROM `{CAT}`.information_schema.table_tags WHERE schema_name = '{SCH}'")
    except Exception as e:  # noqa: BLE001
        log.warning("catálogo: %s", e)
    cert = sorted({t["table_name"] for t in tags if t["tag_name"] == "system.certification_status" and t["tag_value"] == "certified"})
    por_sub = {}
    for t in tags:
        por_sub.setdefault(t["tag_name"], []).append(t["table_name"])
    out = {"dominio": {"id": DOM_ID, "nome": dom.get("display_name", DOM_NOME), "subtitulo": "", "descricao": dom.get("description", ""), "erro": erro},
           "subdominios": [{"id": s["name"], "nome": s["display_name"].split("/", 1)[-1], "tag": s["display_name"], "subtitulo": (s.get("description") or "")[:140],
                            "ativos": sorted(por_sub.get(s["display_name"], []))} for s in subs],
           "pages": sorted(pages, key=lambda p: (p["estado"] != "PUBLISHED", p["titulo"] or "")),
           "metric_views": mvs, "certificados": cert,
           "links": {"ontology": f"{HOST}/discover/ontology", "genie": f"{HOST}/genie/rooms/{GENIE_ID}" if GENIE_ID else None,
                     "catalogo": f"{HOST}/explore/data/{CAT}/{SCH}"},
           "fonte": f"{CAT}.{SCH}"}
    _cache[chave] = (time.time(), out)
    return out


@app.get("/api/page")
def page(id: str, request: Request):
    r = mcp_chamar(request, "ontology_get_asset_info", {"asset_id": id, "asset_type": "knowledge_page"}) or {}
    corpo = (r.get("knowledge_page") or {}).get("body") or r.get("texto", "")
    meta = next((p for p in ontologia(request)["pages"] if p["id"] == id), {})
    return {"titulo": meta.get("titulo", id), "corpo": corpo, "sinonimos": meta.get("sinonimos", []), "estado": meta.get("estado")}


# ----------------------------------------------------------------------------- MCP do Genie One
try:
    _WS_ID = w.get_workspace_id()
except Exception:  # noqa: BLE001
    _WS_ID = None
MCP_URL = f"{HOST}/ai-gateway/mcp-services/system.ai.genie_one_mcp" + (f"?o={_WS_ID}" if _WS_ID else "")
try:  # mcp 1.x
    from mcp.client.streamable_http import streamablehttp_client as _shc

    def abrir_mcp(url, headers):
        return _shc(url, headers=headers, timeout=60)
except ImportError:  # mcp 2.x
    from mcp.client.streamable_http import create_mcp_http_client, streamable_http_client as _shc

    def abrir_mcp(url, headers):
        return _shc(url, http_client=create_mcp_http_client(headers=headers))

FERRAMENTAS_MCP = ("ontology_search", "ontology_get_asset_info", "ontology_list_domains", "ontology_create_page")


async def _mcp(req, chamadas):
    """Abre uma sessão MCP como o usuário. chamadas=None lista ferramentas; senão executa [(nome, args)]."""
    from mcp.client.session import ClientSession

    async with abrir_mcp(MCP_URL, _headers(req)) as (r, wr, *_):
        async with ClientSession(r, wr) as s:
            await s.initialize()
            if chamadas is None:
                return (await s.list_tools()).tools
            res = []
            for nome, args in chamadas:
                out = await s.call_tool(nome, args)
                txt = " ".join(getattr(c, "text", "") for c in (out.content or []))
                res.append(out.structuredContent or {"texto": txt})
            return res


def mcp_ferramentas(req):
    chave = ("tools", _usuario(req))
    if chave not in _cache:
        tools = asyncio.run(_mcp(req, None))
        _cache[chave] = [t for t in tools if t.name in FERRAMENTAS_MCP]
    return _cache[chave]


def mcp_chamar(req, nome, args):
    return asyncio.run(_mcp(req, [(nome, args)]))[0]


@app.get("/api/mcp")
def mcp_info(request: Request):
    try:
        return {"url": MCP_URL, "ferramentas": [{"nome": t.name, "descricao": (t.description or "")[:200]} for t in mcp_ferramentas(request)]}
    except Exception as e:  # noqa: BLE001
        return {"url": MCP_URL, "erro": str(e)[:400], "ferramentas": []}


# ----------------------------------------------------------------------------- Genie do domínio
def genie(req, pergunta, conversa=None):
    cli = _ws(req)
    if conversa:
        m = cli.api_client.do("POST", f"/api/2.0/genie/spaces/{GENIE_ID}/conversations/{conversa}/messages", body={"content": pergunta})
    else:
        m = cli.api_client.do("POST", f"/api/2.0/genie/spaces/{GENIE_ID}/start-conversation", body={"content": pergunta})
    conv, mid = m["conversation_id"], m.get("message_id") or m.get("id")
    for _ in range(90):
        msg = cli.api_client.do("GET", f"/api/2.0/genie/spaces/{GENIE_ID}/conversations/{conv}/messages/{mid}")
        if msg.get("status") in ("COMPLETED", "FAILED", "CANCELLED"):
            break
        time.sleep(2)
    out = {"conversa": conv, "status": msg.get("status"), "texto": "", "sql": None, "colunas": [], "linhas": []}
    for a in msg.get("attachments") or []:
        if a.get("text"):
            out["texto"] += a["text"].get("content", "")
        if a.get("query"):
            out["sql"] = a["query"].get("query")
            out["descricao_sql"] = a["query"].get("description")
            try:
                r = cli.api_client.do("GET", f"/api/2.0/genie/spaces/{GENIE_ID}/conversations/{conv}/messages/{mid}/attachments/{a['attachment_id']}/query-result")
                sr = r.get("statement_response", {})
                out["colunas"] = [c["name"] for c in sr.get("manifest", {}).get("schema", {}).get("columns", [])]
                out["linhas"] = (sr.get("result", {}).get("data_array") or [])[:50]
            except Exception as e:  # noqa: BLE001
                log.warning("resultado Genie: %s", e)
    return out


# ----------------------------------------------------------------------------- agente
SISTEMA = f"""Você é o assistente de dados da {DOM_NOME} (aluguel de carros, frota, manutenção, seminovos e gestão de frotas).
Fonte da verdade: o domínio "{DOM_NOME}" no Unity Ontology.
Regras:
1. Para entender termos de negócio (ex.: utilização, diária média, desmobilização), chame ontology_search ANTES de responder; se precisar do texto completo de uma Page, use ontology_get_asset_info.
2. Para números, chame perguntar_ao_genie com uma pergunta clara (o Genie usa as metric views oficiais). Nunca invente números.
3. Se o usuário corrigir ou ensinar uma definição, ofereça salvar e, com o ok dele, use ontology_create_page (vira rascunho para o dono do domínio aprovar) com domain="domains/{DOM_ID}".
4. Responda em português do Brasil, curto, citando a definição oficial usada (nome da Page/métrica). Não exponha dados pessoais.
"""

FERR_GENIE = {"type": "function", "function": {
    "name": "perguntar_ao_genie",
    "description": f"Pergunta em linguagem natural ao agente Genie do domínio {DOM_NOME}; devolve resposta, SQL e linhas do resultado.",
    "parameters": {"type": "object", "properties": {"pergunta": {"type": "string"}}, "required": ["pergunta"]}}}


def _llm(req, mensagens, ferramentas):
    body = {"messages": mensagens, "tools": ferramentas, "max_tokens": 4000}
    erros = []
    for cli in (_ws(req), w):
        try:
            return cli.api_client.do("POST", f"/serving-endpoints/{MODELO}/invocations", body=body)
        except Exception as e:  # noqa: BLE001
            erros.append(str(e)[:300])
    raise RuntimeError(" | ".join(erros))


def _texto(msg):
    c = msg.get("content")
    if isinstance(c, list):
        return " ".join(b.get("text", "") for b in c if isinstance(b, dict) and b.get("type", "text") == "text")
    return c or ""


@app.post("/api/chat")
async def chat(request: Request):
    dados = await request.json()
    historico = dados.get("historico", [])[-10:]
    pergunta = (dados.get("pergunta") or "").strip()[:2000]
    if not pergunta:
        return JSONResponse({"erro": "pergunta vazia"}, 400)

    def rodar():
        passos, genie_res = [], None
        try:
            tools_mcp = mcp_ferramentas(request)
            ferramentas = [{"type": "function", "function": {"name": t.name, "description": (t.description or "")[:1000],
                                                             "parameters": t.inputSchema or {"type": "object", "properties": {}}}} for t in tools_mcp]
        except Exception as e:  # noqa: BLE001
            passos.append({"ferramenta": "mcp", "erro": f"MCP indisponível: {str(e)[:200]}"})
            ferramentas = []
        if GENIE_ID:
            ferramentas.append(FERR_GENIE)
        msgs = [{"role": "system", "content": SISTEMA}] + historico + [{"role": "user", "content": pergunta}]
        for _ in range(8):
            r = _llm(request, msgs, ferramentas)
            msg = (r.get("choices") or [{}])[0].get("message", {})
            chamadas = msg.get("tool_calls") or []
            if not chamadas:
                return {"resposta": _texto(msg), "passos": passos, "genie": genie_res}
            msgs.append({"role": "assistant", "content": _texto(msg) or None, "tool_calls": chamadas})
            for c in chamadas:
                nome = c["function"]["name"]
                try:
                    args = json.loads(c["function"].get("arguments") or "{}")
                except Exception:  # noqa: BLE001
                    args = {}
                try:
                    if nome == "perguntar_ao_genie":
                        genie_res = genie(request, args.get("pergunta", pergunta))
                        saida = {k: genie_res[k] for k in ("texto", "sql", "colunas", "status")} | {"linhas": genie_res["linhas"][:20]}
                    else:
                        saida = mcp_chamar(request, nome, args)
                    passos.append({"ferramenta": nome, "args": args, "resumo": json.dumps(saida, ensure_ascii=False)[:600]})
                except Exception as e:  # noqa: BLE001
                    saida = {"erro": str(e)[:400]}
                    passos.append({"ferramenta": nome, "args": args, "erro": str(e)[:300]})
                msgs.append({"role": "tool", "tool_call_id": c["id"], "content": json.dumps(saida, ensure_ascii=False)[:12000]})
        return {"resposta": "Não consegui concluir em poucas etapas; tente reformular.", "passos": passos, "genie": genie_res}

    try:
        return await asyncio.to_thread(rodar)
    except Exception as e:  # noqa: BLE001
        log.exception("chat")
        return JSONResponse({"erro": str(e)[:500]}, 500)


@app.get("/api/config")
def config(request: Request):
    return {"dominio": DOM_NOME, "fonte": f"{CAT}.{SCH}", "genie": bool(GENIE_ID), "modelo": MODELO, "usuario": _usuario(request), "mcp": MCP_URL}


@app.get("/")
def index():
    return FileResponse(os.path.join(BASE, "static", "index.html"))
