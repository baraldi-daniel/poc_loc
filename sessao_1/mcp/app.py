"""🔎 Detetive de Carros da Localiza — MCP hospedado num Databricks App.

Busca por DESCRIÇÃO (texto livre) ou por FOTO de um carro:
  1. laudo  → a IA entende o pedido (categoria, câmbio, pessoas, orçamento, cidade, dias, alugar ou comprar) ou identifica o carro da foto
  2. busca  → grupos de carro equivalentes para alugar (diária de tabela e modelos), disponibilidade por agência e seminovos parecidos à venda

Ferramentas: investigar_descricao, investigar_imagem, disponibilidade, cotar_aluguel, buscar_seminovos.
Tudo roda com a identidade de quem chama (token repassado pelo Databricks Apps). Endpoint: https://<app>/mcp
"""
import json
import logging
import os
import re
from typing import Optional

from databricks.sdk import WorkspaceClient
from mcp.server.fastmcp import Context, FastMCP
from mcp.server.transport_security import TransportSecuritySettings

log = logging.getLogger("detetive-carros")
logging.basicConfig(level=logging.INFO)

CAT = os.getenv("LZ_CATALOGO", "localiza")
SCH = os.getenv("LZ_SCHEMA", "locacao")
FQ = f"`{CAT}`.`{SCH}`"
WAREHOUSE = os.getenv("LZ_WAREHOUSE_ID", "")
MODELO = os.getenv("LZ_MODELO_VISAO", "databricks-claude-haiku-5-5")

w = WorkspaceClient()
HOST = w.config.host.rstrip("/")
if not HOST.startswith("http"):
    HOST = "https://" + HOST

mcp = FastMCP(
    "detetive-carros-localiza",
    instructions=("Detetive de Carros da Localiza: encontra o carro certo para ALUGAR (grupo de carro, diária, disponibilidade na agência) "
                  "ou para COMPRAR (seminovos à venda), a partir de uma descrição em texto livre ou de uma foto. "
                  "Comece por investigar_descricao ou investigar_imagem; use cotar_aluguel, disponibilidade e buscar_seminovos para detalhar."),
    stateless_http=True,
    json_response=True,
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)

CATEGORIAS = ["Econômico", "Compacto", "Sedã", "SUV", "Executivo", "Picape", "Utilitário", "Elétrico"]


# ----------------------------------------------------------------------------- identidade, SQL e IA
def _cli(ctx: Optional[Context]):
    try:
        req = ctx.request_context.request if ctx else None
        tok = req.headers.get("x-forwarded-access-token") if req else None
        if tok:
            return WorkspaceClient(host=HOST, token=tok, auth_type="pat")
    except Exception as e:  # noqa: BLE001
        log.warning("sem contexto: %s", e)
    return w


def _sql(cli, query, params=None):
    from databricks.sdk.service.sql import StatementParameterListItem
    ps = [StatementParameterListItem(name=k, value=None if v is None else str(v),
                                     type="DOUBLE" if isinstance(v, (int, float)) and not isinstance(v, bool) else "STRING") for k, v in (params or {}).items()]
    r = cli.statement_execution.execute_statement(statement=query, warehouse_id=WAREHOUSE, wait_timeout="50s", parameters=ps or None)
    if r.status and str(r.status.state).endswith("FAILED"):
        raise RuntimeError(r.status.error.message if r.status.error else "falha na consulta")
    cols = [c.name for c in r.manifest.schema.columns] if r.manifest else []
    out = []
    for row in (r.result.data_array or []) if r.result else []:
        d = {}
        for c, v in zip(cols, row):
            d[c] = float(v) if v is not None and re.fullmatch(r"-?\d+(\.\d+)?", str(v)) and c not in ("grupo_id", "placa", "agencia_id") else v
        out.append(d)
    return out


def _llm(cli, conteudo, max_tokens=700):
    body = {"messages": [{"role": "user", "content": conteudo}], "max_tokens": max_tokens}
    for c in (cli, w) if cli is not w else (w,):
        try:
            r = c.api_client.do("POST", f"/serving-endpoints/{MODELO}/invocations", body=body)
            msg = (r.get("choices") or [{}])[0].get("message", {}).get("content")
            if isinstance(msg, list):
                msg = " ".join(b.get("text", "") for b in msg if isinstance(b, dict))
            m = re.search(r"\{.*\}", msg or "", re.S)
            return json.loads(m.group(0)) if m else {}
        except Exception as e:  # noqa: BLE001
            log.warning("llm: %s", e)
    return {}


PROMPT_LAUDO = (
    "Você é o Detetive de Carros da Localiza. {fonte} Devolva SÓ um JSON com: "
    '{{"intencao":"alugar|comprar|ambos","categoria":"uma de {cats}","modelo":"modelo citado ou identificado, ou vazio",'
    '"automatico":true/false/null,"pessoas":numero ou null,"orcamento_diaria":numero ou null,"orcamento_compra":numero ou null,'
    '"km_max":numero ou null,"cidade":"cidade citada ou vazio","dias":numero ou null,"cor":"cor ou vazio","resumo":"1 frase do que a pessoa precisa"}}'
)


def _buscar(cli, laudo):
    cat = laudo.get("categoria") if laudo.get("categoria") in CATEGORIAS else None
    grupos = _sql(cli, f"""SELECT g.grupo_id, g.nome, g.categoria, g.diaria_base, concat_ws(', ', array_sort(collect_set(v.modelo))) modelos
                           FROM {FQ}.grupos_carro g LEFT JOIN {FQ}.veiculos v ON v.grupo_id = g.grupo_id AND v.status <> 'Vendido'
                           WHERE (:cat IS NULL OR g.categoria = :cat) AND (:orc IS NULL OR g.diaria_base <= :orc * 1.15)
                             AND (:auto IS NULL OR :auto = 'false' OR g.grupo_id NOT IN ('A', 'B'))
                           GROUP BY ALL ORDER BY g.diaria_base LIMIT 4""",
                  {"cat": cat, "orc": laudo.get("orcamento_diaria"), "auto": None if laudo.get("automatico") is None else str(bool(laudo.get("automatico"))).lower()})
    if not grupos and cat:
        grupos = _sql(cli, f"SELECT grupo_id, nome, categoria, diaria_base, '' modelos FROM {FQ}.grupos_carro WHERE categoria = :cat", {"cat": cat})
    out = {"laudo": laudo, "grupos_para_alugar": grupos}
    if laudo.get("cidade") and grupos:
        out["disponibilidade"] = _disp(cli, laudo["cidade"], [g["grupo_id"] for g in grupos])
    if laudo.get("dias") and grupos:
        out["cotacao"] = _cotar(grupos[0], int(laudo["dias"]))
    if laudo.get("intencao") in ("comprar", "ambos"):
        out["seminovos"] = _seminovos(cli, laudo.get("modelo") or None, cat, laudo.get("orcamento_compra"), laudo.get("km_max"), None)
    return out


def _disp(cli, cidade, grupos=None):
    return _sql(cli, f"""SELECT a.nome agencia, a.tipo, v.grupo_id, COUNT(*) disponiveis
                         FROM {FQ}.veiculos v JOIN {FQ}.agencias a USING (agencia_id)
                         WHERE v.status = 'Disponível' AND v.negocio = 'Aluguel de Carros' AND lower(a.cidade) LIKE lower(concat('%', :cid, '%'))
                           {"AND v.grupo_id IN (" + ",".join(repr(g) for g in grupos) + ")" if grupos else ""}
                         GROUP BY ALL ORDER BY disponiveis DESC LIMIT 12""", {"cid": cidade})


def _cotar(grupo, dias, corporativo=False, protecao=True):
    fator = (0.75 if dias >= 15 else 1.0) * (0.82 if corporativo else 1.0)
    diarias = round(grupo["diaria_base"] * fator * dias, 2)
    prot = round(diarias * 0.22, 2) if protecao else 0.0
    return {"grupo": grupo["nome"], "dias": dias, "diaria_aplicada": round(grupo["diaria_base"] * fator, 2), "valor_diarias": diarias,
            "protecao_completa": prot, "total_estimado": round(diarias + prot, 2),
            "regras": "Diária de tabela; 25% de desconto a partir de 15 dias; tarifa corporativa 18% menor; proteção completa ≈ 22% das diárias. Valores fictícios."}


def _seminovos(cli, modelo=None, categoria=None, preco_max=None, km_max=None, uf=None):
    return _sql(cli, f"""SELECT * FROM (
                           SELECT v.modelo, v.montadora, g.nome grupo, v.ano_modelo, CAST(v.km_atual AS BIGINT) km, a.cidade, a.uf, v.placa,
                                  ROUND(v.valor_compra * GREATEST(0.55, 1 - 0.011 * months_between(current_date(), v.data_compra)) * 1.08, -2) preco
                           FROM {FQ}.veiculos v JOIN {FQ}.grupos_carro g USING (grupo_id) JOIN {FQ}.agencias a USING (agencia_id)
                           WHERE v.status = 'Em preparação para venda'
                             AND (:mod IS NULL OR lower(v.modelo) LIKE lower(concat('%', :mod, '%')))
                             AND (:cat IS NULL OR g.categoria = :cat) AND (:km IS NULL OR v.km_atual <= :km) AND (:uf IS NULL OR a.uf = upper(:uf)))
                         WHERE :pmax IS NULL OR preco <= :pmax
                         ORDER BY preco LIMIT 8""", {"mod": modelo, "cat": categoria, "km": km_max, "uf": uf, "pmax": preco_max})


# ----------------------------------------------------------------------------- ferramentas
@mcp.tool()
def investigar_descricao(ctx: Context, pedido: str) -> dict:
    """Entende um pedido em texto livre (ex.: "SUV automático para 5 pessoas em Confins por 7 dias até R$ 250 a diária" ou
    "quero comprar um compacto até 70 mil com pouco km") e devolve o laudo + grupos para alugar, disponibilidade, cotação e seminovos parecidos."""
    cli = _cli(ctx)
    laudo = _llm(cli, PROMPT_LAUDO.format(fonte=f'O pedido foi: "{pedido[:1500]}".', cats=", ".join(CATEGORIAS)))
    return _buscar(cli, laudo or {"intencao": "alugar", "resumo": pedido[:200]})


@mcp.tool()
def investigar_imagem(ctx: Context, imagem_base64: str, pedido: str = "", mime: str = "image/jpeg") -> dict:
    """Identifica o carro de uma FOTO (modelo, categoria, cor) e encontra o grupo equivalente para alugar e seminovos parecidos.
    imagem_base64: a imagem em base64 (sem o prefixo data:). pedido: texto opcional (ex.: "quero algo parecido para comprar até 120 mil")."""
    cli = _cli(ctx)
    instr = PROMPT_LAUDO.format(fonte="Olhe a foto, identifique modelo, categoria e cor do carro." + (f' A pessoa também disse: "{pedido[:800]}".' if pedido else ""),
                                cats=", ".join(CATEGORIAS))
    laudo = _llm(cli, [{"type": "image_url", "image_url": {"url": f"data:{mime};base64,{imagem_base64}"}}, {"type": "text", "text": instr}])
    if not pedido and laudo:
        laudo["intencao"] = laudo.get("intencao") or "ambos"
    return _buscar(cli, laudo or {"intencao": "ambos", "resumo": "não consegui identificar o carro na foto"})


@mcp.tool()
def disponibilidade(ctx: Context, cidade: str, grupo_id: Optional[str] = None) -> dict:
    """Carros disponíveis para alugar agora nas agências de uma cidade (opcional: um grupo, ex.: "G")."""
    return {"cidade": cidade, "agencias": _disp(_cli(ctx), cidade, [grupo_id.upper()] if grupo_id else None)}


@mcp.tool()
def cotar_aluguel(ctx: Context, grupo_id: str, dias: int, corporativo: bool = False, protecao_completa: bool = True) -> dict:
    """Cotação estimada de aluguel de um grupo de carro (ex.: "G") por N dias, com regras de desconto e proteção."""
    g = _sql(_cli(ctx), f"SELECT grupo_id, nome, categoria, diaria_base FROM {FQ}.grupos_carro WHERE grupo_id = :g", {"g": grupo_id.upper()[:2]})
    if not g:
        return {"erro": "grupo desconhecido"}
    return _cotar(g[0], max(1, int(dias)), corporativo, protecao_completa)


@mcp.tool()
def buscar_seminovos(ctx: Context, modelo: Optional[str] = None, categoria: Optional[str] = None, preco_max: Optional[float] = None,
                     km_max: Optional[float] = None, uf: Optional[str] = None) -> dict:
    """Seminovos à venda (carros saindo da frota), filtrando por modelo, categoria (Econômico, Compacto, Sedã, SUV, Executivo, Picape, Utilitário, Elétrico),
    preço máximo, km máximo e UF. Preços estimados e fictícios."""
    return {"seminovos": _seminovos(_cli(ctx), modelo, categoria if categoria in CATEGORIAS else None, preco_max, km_max, uf)}


app = mcp.streamable_http_app()
