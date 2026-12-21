"""Localiza · Pergunte aos dados — app que responde com o Genie One pelo MCP.

Fluxo de uma pergunta (tudo com a identidade de quem usa o app, OBO):
  1. POST /api/perguntar  → genie_ask no MCP do Genie One (devolve na hora os ids da resposta)
  2. GET  /api/definicoes → ontology_search no mesmo MCP (~2 s): definições oficiais do Unity Ontology enquanto o Genie trabalha
  3. GET  /api/status     → genie_poll_response até completar; depois genie_get_query_result para tabela e gráfico
"""
import logging
import os
import re
from typing import Optional

from databricks.sdk import WorkspaceClient
from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from mcp.client.session import ClientSession

log = logging.getLogger("localiza")
logging.basicConfig(level=logging.INFO)

DOM_NOME = os.getenv("LZ_DOMINIO", "Localiza")
CAT = os.getenv("LZ_CATALOGO", "localiza")
SCH = os.getenv("LZ_SCHEMA", "locacao")

w = WorkspaceClient()
HOST = w.config.host.rstrip("/")
if not HOST.startswith("http"):
    HOST = "https://" + HOST
try:
    WS_ID = w.get_workspace_id()
except Exception:  # noqa: BLE001
    WS_ID = None
MCP_URL = f"{HOST}/ai-gateway/mcp-services/system.ai.genie_one_mcp" + (f"?o={WS_ID}" if WS_ID else "")

try:  # mcp 1.x
    from mcp.client.streamable_http import streamablehttp_client as _shc

    def abrir_mcp(url, headers):
        return _shc(url, headers=headers, timeout=90)
except ImportError:  # mcp 2.x
    from mcp.client.streamable_http import create_mcp_http_client, streamable_http_client as _shc

    def abrir_mcp(url, headers):
        return _shc(url, http_client=create_mcp_http_client(headers=headers))

app = FastAPI(title="Localiza · Pergunte aos dados")
BASE = os.path.dirname(os.path.abspath(__file__))
app.mount("/static", StaticFiles(directory=os.path.join(BASE, "static")), name="static")


def _headers(req: Optional[Request]):
    tok = req.headers.get("x-forwarded-access-token") if req else None
    return {"Authorization": f"Bearer {tok}"} if tok else w.config.authenticate()


def _usuario(req):
    return req.headers.get("x-forwarded-email") or req.headers.get("x-forwarded-preferred-username") or "app"


async def mcp(req, chamadas):
    """Uma sessão MCP como o usuário, executando [(ferramenta, argumentos)] em sequência."""
    async with abrir_mcp(MCP_URL, _headers(req)) as (r, wr, *_):
        async with ClientSession(r, wr) as s:
            await s.initialize()
            out = []
            for nome, args in chamadas:
                res = await s.call_tool(nome, args)
                if res.isError:
                    raise RuntimeError(" ".join(getattr(c, "text", "") for c in res.content or [])[:400])
                out.append(res.structuredContent or {"texto": " ".join(getattr(c, "text", "") for c in res.content or [])})
            return out


def erro(e):
    msg = str(e)
    if "429" in msg or "RATE" in msg.upper():
        msg = "Muitas perguntas em sequência. Aguarde alguns segundos e tente de novo."
    log.warning("erro: %s", msg[:300])
    return JSONResponse({"erro": msg[:400]}, 500)


@app.post("/api/perguntar")
async def perguntar(request: Request):
    d = await request.json()
    pergunta = (d.get("pergunta") or "").strip()[:2000]
    if not pergunta:
        return JSONResponse({"erro": "pergunta vazia"}, 400)
    args = {"question": pergunta if d.get("conversation_id") else f"{pergunta} (dados da {DOM_NOME})"}
    if d.get("conversation_id"):
        args["conversation_id"] = d["conversation_id"]
    try:
        st = (await mcp(request, [("genie_ask", args)]))[0]
        return {k: st.get(k) for k in ("conversation_id", "response_id", "status")}
    except Exception as e:  # noqa: BLE001
        return erro(e)


_glossario = {"t": 0, "nomes": set()}


def paginas_do_dominio():
    """Nomes das Pages do domínio (índice gravado pelo notebook), para não mostrar definições de outros domínios da conta."""
    import time
    if time.time() - _glossario["t"] > 600:
        try:
            wh = os.getenv("LZ_WAREHOUSE_ID", "")
            r = w.statement_execution.execute_statement(statement=f"SELECT name FROM `{CAT}`.`{SCH}`.ontologia_glossario", warehouse_id=wh, wait_timeout="30s")
            _glossario.update(t=time.time(), nomes={x[0] for x in (r.result.data_array or [])} if r.result else set())
        except Exception as e:  # noqa: BLE001
            log.warning("glossário: %s", e)
    return _glossario["nomes"]


@app.get("/api/definicoes")
async def definicoes(q: str, request: Request):
    try:
        r = (await mcp(request, [("ontology_search", {"user_question": q[:500], "search_query": f"{DOM_NOME} {q[:300]}", "max_results": 6})]))[0]
        pages = [{"titulo": p.get("display_name"), "descricao": p.get("description") or "", "sinonimos": p.get("synonyms") or [],
                  "url": f"{HOST}/one/discover/pages/{p['name'].split('/')[-1]}" + (f"?o={WS_ID}" if WS_ID else "")}
                 for p in r.get("pages") or [] if p.get("name") and (not paginas_do_dominio() or p["name"] in paginas_do_dominio())]
        return {"pages": pages[:3]}
    except Exception as e:  # noqa: BLE001
        log.warning("definicoes: %s", e)
        return {"pages": []}


@app.get("/api/status")
async def status(c: str, r: str, request: Request):
    if not (re.fullmatch(r"[0-9a-f]{20,40}", c) and re.fullmatch(r"[0-9a-f]{20,40}", r)):
        return JSONResponse({"erro": "ids inválidos"}, 400)
    try:
        st = (await mcp(request, [("genie_poll_response", {"conversation_id": c, "response_id": r})]))[0]
        out = {"status": st.get("status"), "deep_link": st.get("deep_link"), "progresso": st.get("progress") or st.get("status_message")}
        if st.get("status") == "completed":
            out["resposta"] = st.get("final_answer") or ""
            itens = [q for q in (st.get("query_items") or []) if q.get("item_id")][:3]
            if itens:
                res = await mcp(request, [("genie_get_query_result", {"conversation_id": c, "response_id": r, "item_id": q["item_id"]}) for q in itens])
                out["resultados"] = [{"colunas": [x["name"] for x in q.get("columns") or []],
                                      "tipos": [x.get("type_text") for x in q.get("columns") or []],
                                      "linhas": (q.get("rows") or [])[:60]} for q in res if q.get("columns")]
        elif st.get("status") not in ("in_progress", None):
            out["resposta"] = st.get("final_answer") or st.get("error") or "O Genie One não conseguiu responder. Tente reformular."
        return out
    except Exception as e:  # noqa: BLE001
        return erro(e)


@app.get("/api/config")
def config(request: Request):
    return {"usuario": _usuario(request), "dominio": DOM_NOME, "fonte": f"{CAT}.{SCH}", "mcp": MCP_URL}


@app.get("/")
def index():
    return FileResponse(os.path.join(BASE, "static", "index.html"))
