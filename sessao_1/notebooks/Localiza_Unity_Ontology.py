# Databricks notebook source
# MAGIC %md
# MAGIC # Localiza · da tabela ao agente: camada semântica → metric views → ontologia → Genie → app → MCP
# MAGIC
# MAGIC | Parte | O que faz | Onde aparece |
# MAGIC |---|---|---|
# MAGIC | 1 | **Dados**: usa as tabelas do schema escolhido ou, se estiver vazio, gera dados fictícios de locação | Catalog |
# MAGIC | 2 | **Camada semântica**: descrições, chaves, relacionamentos e máscara LGPD | Catalog → tabela/coluna |
# MAGIC | 3 | **Metric views**: métricas oficiais definidas uma vez | Catalog / Ontology → Metric views |
# MAGIC | 4 | **Ontologia**: domínio, subdomínios, tags, certificação, glossário (Pages) e fila de revisão | Discover → Ontology |
# MAGIC | 5 | **Genie**: agente do domínio sobre as métricas oficiais | Ontology → Agents / Genie |
# MAGIC | 6 | **App**: *Pergunte aos dados* — responde com o **Genie One via MCP**, mostrando as definições oficiais do Unity Ontology | Compute → Apps |
# MAGIC | 7 | **MCP**: o MCP gerenciado do Genie One e um MCP próprio hospedado em app, o **Detetive de Carros** (busca por descrição ou foto) | Playground / Claude / Cursor |
# MAGIC
# MAGIC **Como usar:** ajuste os parâmetros no topo (catálogo, schema, domínio…) e clique em **Run all**. Pode rodar quantas vezes quiser: nada é duplicado.
# MAGIC
# MAGIC - Schema **vazio** (ou `dados = ficticios`): gera uma base fictícia de locação (agências, frota, reservas, contratos, manutenção, seminovos, gestão de frotas) com conteúdo curado.
# MAGIC - Schema **com tabelas da Localiza** (`dados = existentes`): a IA escreve as descrições que faltam, propõe metric views e **propõe** o glossário como rascunho para o dono do domínio aprovar.

# COMMAND ----------

# MAGIC %md ## Parte 0 · Parâmetros

# COMMAND ----------

%pip install -q "mcp>=1.9,<2" "databricks-sdk>=0.50.0"
dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("catalogo", "localiza", "1. Catálogo")
dbutils.widgets.text("schema", "locacao", "2. Schema")
dbutils.widgets.dropdown("dados", "auto", ["auto", "ficticios", "existentes"], "3. Dados")
dbutils.widgets.text("dominio", "Localiza", "4. Domínio (tag governada)")
dbutils.widgets.text("dominio_id", "localiza-demo", "5. ID do domínio")
dbutils.widgets.text("local_armazenamento", "", "6. Local do catálogo (s3://… se precisar criar)")
dbutils.widgets.text("modelo", "databricks-claude-sonnet-5-5", "7. Modelo de IA")
dbutils.widgets.text("warehouse_id", "", "8. Warehouse (vazio = automático)")
dbutils.widgets.text("app_nome", "localiza-ontologia", "9. Nome do app")
dbutils.widgets.dropdown("criar_app", "sim", ["sim", "nao"], "10. Publicar o app")

CAT = dbutils.widgets.get("catalogo").strip()
SCH = dbutils.widgets.get("schema").strip()
DADOS = dbutils.widgets.get("dados")
DOM = dbutils.widgets.get("dominio").strip()
DOM_ID = dbutils.widgets.get("dominio_id").strip()
LOCAL = dbutils.widgets.get("local_armazenamento").strip()
MODELO = dbutils.widgets.get("modelo").strip()
WH = dbutils.widgets.get("warehouse_id").strip()
APP = dbutils.widgets.get("app_nome").strip()
CRIAR_APP = dbutils.widgets.get("criar_app") == "sim"
FQ = f"`{CAT}`.`{SCH}`"
FQN = f"{CAT}.{SCH}"

import json, re, time
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError

w = WorkspaceClient()
HOST = w.config.host.rstrip("/")
WS_ID = w.get_workspace_id()
EU = w.current_user.me().user_name


def api(method, path, body=None, query=None, ok_erros=()):
    """Chamada REST no workspace; devolve dict ou None quando o erro está em ok_erros."""
    try:
        return w.api_client.do(method, path, body=body, query=query) or {}
    except DatabricksError as e:
        msg = f"{getattr(e, 'error_code', '')} {type(e).__name__} {e}".lower()
        if any(k.lower() in msg for k in ok_erros) or ("not_found" in [k.lower() for k in ok_erros] and ("notfound" in msg or "not found" in msg)):
            return None
        raise


def q(sql):
    return spark.sql(sql)


if not WH:
    _whs = list(w.warehouses.list())
    WH = next((x.id for x in _whs if str(x.state).endswith("RUNNING")), _whs[0].id)
print(f"destino={FQN} · dados={DADOS} · domínio={DOM} ({DOM_ID}) · warehouse={WH} · usuário={EU}")

# COMMAND ----------

# MAGIC %md ## Parte 1 · Dados
# MAGIC Cria o catálogo e o schema se não existirem. Se o schema estiver vazio (ou `dados = ficticios`), gera a base fictícia.

# COMMAND ----------

existe_cat = CAT in [c.name for c in w.catalogs.list()]
if not existe_cat:
    try:
        q(f"CREATE CATALOG IF NOT EXISTS `{CAT}`" + (f" MANAGED LOCATION '{LOCAL}'" if LOCAL else ""))
    except Exception as e:
        if LOCAL:
            raise
        # o metastore não tem storage padrão: usa a primeira external location disponível
        loc = next(iter(w.external_locations.list()), None)
        assert loc, f"Não consegui criar o catálogo {CAT}: informe o parâmetro 'local_armazenamento'. Erro: {str(e)[:200]}"
        LOCAL = loc.url.rstrip("/") + f"/{CAT}"
        q(f"CREATE CATALOG IF NOT EXISTS `{CAT}` MANAGED LOCATION '{LOCAL}'")
    print("catálogo criado:", CAT, LOCAL or "(storage padrão)")
q(f"CREATE SCHEMA IF NOT EXISTS {FQ} COMMENT 'Localiza: locação de veículos, frota, seminovos e gestão de frotas (base para o Unity Ontology).'")

TABELAS_EXISTENTES = [r.tableName for r in q(f"SHOW TABLES IN {FQ}").collect() if not r.isTemporary]
DEMO_TABELAS = {"agencias", "grupos_carro", "clientes", "veiculos", "reservas", "contratos_locacao", "manutencoes", "vendas_seminovos", "contratos_frota"}
GERAR = DADOS == "ficticios" or (DADOS == "auto" and not TABELAS_EXISTENTES)
# demo = base fictícia (gerada agora ou numa execução anterior); cliente = tabelas da Localiza
MODO = "demo" if GERAR or (DADOS == "auto" and DEMO_TABELAS <= set(TABELAS_EXISTENTES)) else "cliente"
if MODO == "cliente":
    TABELAS_CLIENTE = [t for t in TABELAS_EXISTENTES if not t.startswith("mv_")]
    assert TABELAS_CLIENTE, f"Nenhuma tabela em {FQN}. Use dados = auto/ficticios ou copie as tabelas para cá."
    print(f"Usando {len(TABELAS_CLIENTE)} tabelas existentes:", ", ".join(TABELAS_CLIENTE))
else:
    print("Base fictícia:", "gerando agora" if GERAR else "já existe (reaproveitada)")

# COMMAND ----------

if GERAR:
    import numpy as np
    import pandas as pd
    from datetime import date

    rng = np.random.default_rng(42)
    HOJE = date.today()
    INICIO = pd.Timestamp("2025-01-01")
    DIAS_PERIODO = (pd.Timestamp(HOJE) - INICIO).days

    def salvar(pdf, nome, comentario):
        spark.createDataFrame(pdf).writeTo(f"{FQN}.{nome}").createOrReplace()
        q(f"COMMENT ON TABLE {FQ}.`{nome}` IS '{comentario}'")
        print(f"{nome:<20} {len(pdf):>8,} linhas")

    # ---- agências
    cidades = [("São Paulo", "SP", "Sudeste", 1), ("Campinas", "SP", "Sudeste", 1), ("Guarulhos", "SP", "Sudeste", 1), ("Ribeirão Preto", "SP", "Sudeste", 1),
               ("Rio de Janeiro", "RJ", "Sudeste", 1), ("Niterói", "RJ", "Sudeste", 0), ("Belo Horizonte", "MG", "Sudeste", 1), ("Uberlândia", "MG", "Sudeste", 1),
               ("Vitória", "ES", "Sudeste", 1), ("Curitiba", "PR", "Sul", 1), ("Londrina", "PR", "Sul", 1), ("Porto Alegre", "RS", "Sul", 1),
               ("Florianópolis", "SC", "Sul", 1), ("Joinville", "SC", "Sul", 1), ("Brasília", "DF", "Centro-Oeste", 1), ("Goiânia", "GO", "Centro-Oeste", 1),
               ("Cuiabá", "MT", "Centro-Oeste", 1), ("Campo Grande", "MS", "Centro-Oeste", 1), ("Salvador", "BA", "Nordeste", 1), ("Recife", "PE", "Nordeste", 1),
               ("Fortaleza", "CE", "Nordeste", 1), ("Natal", "RN", "Nordeste", 1), ("Maceió", "AL", "Nordeste", 1), ("São Luís", "MA", "Nordeste", 1),
               ("Manaus", "AM", "Norte", 1), ("Belém", "PA", "Norte", 1), ("Porto Velho", "RO", "Norte", 0)]
    ag = []
    for cid, uf, reg, aero in cidades:
        tipos = (["Aeroporto"] if aero else []) + ["Bairro"] * int(rng.integers(2, 6)) + (["Shopping"] if rng.random() < 0.5 else [])
        for i, t in enumerate(tipos):
            ag.append(dict(agencia_id=f"AG{len(ag) + 1:04d}", nome=f"{cid} · {t}" + (f" {i}" if t == "Bairro" else ""), cidade=cid, uf=uf, regiao=reg, tipo=t,
                           data_abertura=pd.Timestamp("2005-01-01") + pd.Timedelta(days=int(rng.integers(0, 7000)))))
    agencias = pd.DataFrame(ag)
    agencias["data_abertura"] = agencias["data_abertura"].dt.date
    salvar(agencias, "agencias", "Agências de aluguel de carros (aeroporto, bairro e shopping) com cidade, UF e região. Dados fictícios.")

    # ---- grupos de carro
    grupos = pd.DataFrame([
        ("A", "Grupo A · Econômico", "Econômico", 119.0, ["Fiat Mobi", "Renault Kwid"]),
        ("B", "Grupo B · Compacto", "Compacto", 139.0, ["Fiat Argo", "Hyundai HB20", "Chevrolet Onix", "VW Polo"]),
        ("C", "Grupo C · Compacto automático", "Compacto", 159.0, ["Hyundai HB20 automático", "Chevrolet Onix automático", "VW Polo automático"]),
        ("F", "Grupo F · Sedã", "Sedã", 189.0, ["Chevrolet Onix Plus", "VW Virtus", "Nissan Versa"]),
        ("G", "Grupo G · SUV compacto", "SUV", 219.0, ["Fiat Pulse", "VW T-Cross", "Hyundai Creta", "Jeep Renegade"]),
        ("H", "Grupo H · SUV médio", "SUV", 289.0, ["Jeep Compass", "Toyota Corolla Cross"]),
        ("K", "Grupo K · Executivo", "Executivo", 399.0, ["Toyota Corolla", "Honda Civic"]),
        ("P", "Grupo P · Picape", "Picape", 259.0, ["Fiat Strada", "Fiat Toro", "Toyota Hilux"]),
        ("U", "Grupo U · Utilitário", "Utilitário", 299.0, ["Fiat Fiorino", "Renault Master"]),
        ("X", "Grupo X · Elétrico", "Elétrico", 329.0, ["BYD Dolphin", "BYD Song Plus"]),
    ], columns=["grupo_id", "nome", "categoria", "diaria_base", "modelos"])
    peso_grupo = np.array([10, 22, 16, 10, 16, 8, 4, 8, 3, 3], float); peso_grupo /= peso_grupo.sum()
    valor_base = dict(A=72e3, B=86e3, C=98e3, F=112e3, G=135e3, H=185e3, K=175e3, P=120e3, U=150e3, X=165e3)
    salvar(grupos.drop(columns="modelos"), "grupos_carro", "Grupos (categorias) de carro oferecidos na locação, com a diária de tabela. Dados fictícios.")

    # ---- clientes (com dados pessoais fictícios)
    nomes = ["Ana", "Bruno", "Carla", "Diego", "Eduarda", "Felipe", "Gabriela", "Henrique", "Isabela", "João", "Larissa", "Marcos", "Natália", "Otávio",
             "Paula", "Rafael", "Sofia", "Thiago", "Vanessa", "William", "Camila", "Lucas", "Mariana", "Pedro", "Beatriz", "Gustavo", "Juliana", "Ricardo"]
    sobrenomes = ["Silva", "Santos", "Oliveira", "Souza", "Lima", "Pereira", "Costa", "Rodrigues", "Almeida", "Nascimento", "Carvalho", "Araújo", "Ribeiro",
                  "Martins", "Rocha", "Ferreira", "Barbosa", "Gomes", "Teixeira", "Mendes"]
    empresas = ["Agro", "Logística", "Engenharia", "Saúde", "Varejo", "Energia", "Tecnologia", "Mineração", "Construtora", "Alimentos", "Telecom", "Serviços"]
    N_CLI = 25000
    tipo = np.where(rng.random(N_CLI) < 0.86, "PF", "PJ")
    seg_pf = rng.choice(["Lazer", "Motorista de aplicativo", "Viagem a trabalho"], N_CLI, p=[0.62, 0.18, 0.20])
    seg_pj = rng.choice(["Corporativo", "Gestão de Frotas"], N_CLI, p=[0.65, 0.35])
    nome_pf = [f"{a} {b} {c}" for a, b, c in zip(rng.choice(nomes, N_CLI), rng.choice(sobrenomes, N_CLI), rng.choice(sobrenomes, N_CLI))]
    nome_pj = [f"{b} {e} Ltda." for b, e in zip(rng.choice(sobrenomes, N_CLI), rng.choice(empresas, N_CLI))]
    doc = [f"{rng.integers(100, 999)}.{rng.integers(100, 999)}.{rng.integers(100, 999)}-{rng.integers(10, 99)}" if t == "PF" else
           f"{rng.integers(10, 99)}.{rng.integers(100, 999)}.{rng.integers(100, 999)}/0001-{rng.integers(10, 99)}" for t in tipo]
    ufs = agencias.uf.unique()
    clientes = pd.DataFrame(dict(
        cliente_id=[f"CL{i:06d}" for i in range(1, N_CLI + 1)], tipo_pessoa=tipo,
        nome=np.where(tipo == "PF", nome_pf, nome_pj), documento=doc,
        email=[f"cliente{i:06d}@example.com" for i in range(1, N_CLI + 1)],
        segmento=np.where(tipo == "PF", seg_pf, seg_pj), uf=rng.choice(ufs, N_CLI),
        nivel_fidelidade=rng.choice(["Básico", "Prata", "Ouro", "Platinum"], N_CLI, p=[0.55, 0.25, 0.15, 0.05]),
        data_cadastro=(pd.Timestamp("2015-01-01") + pd.to_timedelta(rng.integers(0, 4000, N_CLI), "D")).date))
    salvar(clientes, "clientes", "Clientes pessoa física e jurídica (segmento, UF e nível do programa de fidelidade). Contém dados pessoais fictícios (nome, documento, e-mail).")

    # ---- frota
    N_VEI = 9000
    g_idx = rng.choice(len(grupos), N_VEI, p=peso_grupo)
    negocio = np.where(rng.random(N_VEI) < 0.70, "Aluguel de Carros", "Gestão de Frotas")
    compra = INICIO - pd.Timedelta(days=700) + pd.to_timedelta(rng.integers(0, DIAS_PERIODO + 650, N_VEI), "D")
    compra = compra.where(compra <= pd.Timestamp(HOJE) - pd.Timedelta(days=20), pd.Timestamp(HOJE) - pd.Timedelta(days=20))
    idade_d = (pd.Timestamp(HOJE) - compra).days.values
    km = (idade_d * rng.uniform(55, 140, N_VEI)).round(0)
    vendido = (idade_d > 420) & (rng.random(N_VEI) < np.clip((idade_d - 420) / 500, 0, 0.85)) & (negocio == "Aluguel de Carros")
    status = np.where(vendido, "Vendido", rng.choice(["Alugado", "Disponível", "Em manutenção", "Em preparação para venda"], N_VEI, p=[0.60, 0.25, 0.09, 0.06]))
    status = np.where((negocio == "Gestão de Frotas") & ~vendido, rng.choice(["Alugado", "Em manutenção"], N_VEI, p=[0.93, 0.07]), status)
    modelos = [rng.choice(grupos.modelos[i]) for i in g_idx]
    ano_modelo = np.minimum(compra.year.values + 1, HOJE.year + 1)
    veiculos = pd.DataFrame(dict(
        placa=[f"{''.join(rng.choice(list('ABCDEFGHIJKLMNOPQRSTUVWXYZ'), 3))}{rng.integers(0, 9)}{rng.choice(list('ABCDEFGHIJ'))}{rng.integers(10, 99)}" for _ in range(N_VEI)],
        modelo=modelos, montadora=[m.split(" ")[0] for m in modelos], grupo_id=grupos.grupo_id.values[g_idx], ano_modelo=ano_modelo,
        negocio=negocio, status=status, agencia_id=rng.choice(agencias.agencia_id, N_VEI),
        data_compra=compra.date, valor_compra=[round(valor_base[grupos.grupo_id[i]] * rng.uniform(0.92, 1.08), -2) for i in g_idx],
        km_atual=km))
    veiculos = veiculos.drop_duplicates("placa").reset_index(drop=True)
    salvar(veiculos, "veiculos", "Frota: um registro por veículo (placa), com grupo, modelo, negócio (aluguel de carros ou gestão de frotas), status, valor de compra e km. Dados fictícios.")

    # ---- reservas e contratos de locação (aluguel de carros)
    N_RES = 80000
    sazon = np.array([1.35, 1.05, 0.95, 0.95, 0.9, 1.0, 1.35, 1.1, 0.95, 1.0, 1.05, 1.4])
    dia = rng.integers(0, DIAS_PERIODO + 45, N_RES)
    ret = INICIO + pd.to_timedelta(dia, "D")
    aceita = rng.random(N_RES) < sazon[ret.month.values - 1] / sazon.max()
    ret = ret[aceita]; n = len(ret)
    cli_rac = clientes[clientes.segmento != "Gestão de Frotas"].reset_index(drop=True)
    ci = rng.integers(0, len(cli_rac), n)
    seg = cli_rac.segmento.values[ci]
    canal = np.where(seg == "Corporativo", "Corporativo", rng.choice(["App", "Site", "Agência", "Agência de viagem"], n, p=[0.40, 0.30, 0.18, 0.12]))
    dias_loc = np.where(seg == "Motorista de aplicativo", rng.choice([7, 15, 30], n, p=[0.2, 0.3, 0.5]), np.clip(rng.geometric(0.22, n), 1, 21))
    gi = rng.choice(len(grupos), n, p=peso_grupo)
    futuro = ret > pd.Timestamp(HOJE)
    st = rng.choice(["Concluída", "Cancelada", "No-show"], n, p=[0.83, 0.12, 0.05])
    st = np.where(futuro, "Confirmada", st)
    reservas = pd.DataFrame(dict(
        reserva_id=[f"RS{i:07d}" for i in range(1, n + 1)], cliente_id=cli_rac.cliente_id.values[ci],
        agencia_retirada=rng.choice(agencias.agencia_id, n, p=np.where(agencias.tipo == "Aeroporto", 3.0, 1.0) / np.where(agencias.tipo == "Aeroporto", 3.0, 1.0).sum()),
        grupo_id=grupos.grupo_id.values[gi], canal=canal,
        data_reserva=(ret - pd.to_timedelta(rng.integers(0, 40, n), "D")).date, data_retirada_prevista=ret.date,
        dias_previstos=dias_loc, status=st))
    salvar(reservas, "reservas", "Reservas de aluguel de carros: canal, grupo, agência de retirada, data prevista e status (Concluída, Cancelada, No-show ou Confirmada). Dados fictícios.")

    rac = veiculos[(veiculos.negocio == "Aluguel de Carros")]
    placas_por_grupo = {g: d.placa.values for g, d in rac.groupby("grupo_id")}
    con = reservas[reservas.status == "Concluída"].reset_index(drop=True)
    m = len(con)
    diaria_tab = con.grupo_id.map(grupos.set_index("grupo_id").diaria_base).values
    fator = np.where(con.canal == "Corporativo", 0.82, 1.0) * np.where(con.dias_previstos >= 15, 0.75, 1.0) * sazon[pd.to_datetime(con.data_retirada_prevista).dt.month.values - 1] ** 0.5
    diarias = np.maximum(1, con.dias_previstos.values + rng.choice([0, 0, 0, 1, -1], m))
    valor_diarias = (diaria_tab * fator * diarias * rng.uniform(0.9, 1.1, m)).round(2)
    desconto = np.where(rng.random(m) < 0.25, (valor_diarias * rng.uniform(0.05, 0.15, m)).round(2), 0.0)
    protecoes = (valor_diarias * rng.choice([0.0, 0.15, 0.22, 0.30], m, p=[0.15, 0.35, 0.35, 0.15])).round(2)
    extras = np.where(rng.random(m) < 0.3, rng.choice([35.0, 60.0, 90.0, 150.0], m), 0.0)
    retirada = pd.to_datetime(con.data_retirada_prevista)
    seg_c = con.cliente_id.map(clientes.set_index("cliente_id").segmento).values
    ag_uf = agencias.set_index("agencia_id").uf
    mesma = rng.random(m) < 0.9
    outras = rng.choice(agencias.agencia_id, m)
    contratos = pd.DataFrame(dict(
        contrato_id=[f"CT{i:07d}" for i in range(1, m + 1)], reserva_id=con.reserva_id, cliente_id=con.cliente_id,
        placa=[rng.choice(placas_por_grupo[g]) for g in con.grupo_id], grupo_id=con.grupo_id, canal=con.canal, segmento_cliente=seg_c,
        agencia_retirada=con.agencia_retirada, agencia_devolucao=np.where(mesma, con.agencia_retirada, outras),
        data_retirada=retirada.dt.date, data_devolucao=(retirada + pd.to_timedelta(diarias, "D")).dt.date,
        diarias=diarias, km_rodados=(diarias * rng.uniform(60, 160, m)).round(0),
        valor_diarias=valor_diarias, valor_protecoes=protecoes, valor_extras=extras, valor_desconto=desconto,
        receita_total=(valor_diarias + protecoes + extras - desconto).round(2)))
    contratos = contratos[pd.to_datetime(contratos.data_retirada) <= pd.Timestamp(HOJE)]
    salvar(contratos, "contratos_locacao", "Contratos de locação (aluguel de carros) fechados a partir das reservas concluídas: diárias, km rodados, proteções, extras, descontos e receita. Dados fictícios.")

    # ---- manutenção
    N_OS = 18000
    pv = veiculos.sample(N_OS, replace=True, random_state=7).reset_index(drop=True)
    tipo_os = rng.choice(["Preventiva", "Corretiva", "Sinistro", "Pneus", "Funilaria e pintura"], N_OS, p=[0.48, 0.24, 0.08, 0.12, 0.08])
    custo_base = dict(Preventiva=650, Corretiva=1800, Sinistro=6500, Pneus=1400, **{"Funilaria e pintura": 2300})
    entrada = INICIO + pd.to_timedelta(rng.integers(0, DIAS_PERIODO, N_OS), "D")
    parado = np.clip(np.round(rng.gamma(2.0, np.array([1.0 if t == "Preventiva" else 3.0 if t != "Sinistro" else 7.0 for t in tipo_os]))), 1, 60)
    manut = pd.DataFrame(dict(
        os_id=[f"OS{i:07d}" for i in range(1, N_OS + 1)], placa=pv.placa, grupo_id=pv.grupo_id, negocio=pv.negocio, tipo=tipo_os,
        oficina=rng.choice(["Rede própria", "Concessionária", "Oficina credenciada"], N_OS, p=[0.45, 0.25, 0.30]),
        data_entrada=entrada.date, data_saida=(entrada + pd.to_timedelta(parado, "D")).date, dias_parado=parado.astype(int),
        custo=[round(custo_base[t] * rng.lognormal(0, 0.35), 2) for t in tipo_os]))
    salvar(manut, "manutencoes", "Ordens de serviço de manutenção da frota (preventiva, corretiva, sinistro, pneus, funilaria): custo e dias parados. Dados fictícios.")

    # ---- seminovos
    vend = veiculos[veiculos.status == "Vendido"].reset_index(drop=True)
    k = len(vend)
    idade_v = (pd.Timestamp(HOJE) - pd.to_datetime(vend.data_compra)).dt.days.values
    dv = pd.to_datetime(vend.data_compra) + pd.to_timedelta(np.clip(rng.integers(400, 900, k), 0, idade_v - 1), "D")
    dv = dv.where(dv >= INICIO, INICIO + pd.to_timedelta(rng.integers(0, 60, k), "D"))
    meses = (dv - pd.to_datetime(vend.data_compra)).dt.days.values / 30.4
    contabil = (vend.valor_compra.values * (1 - 0.011 * meses)).round(-1)
    canal_s = rng.choice(["Varejo", "Atacado"], k, p=[0.62, 0.38])
    margem = np.where(canal_s == "Varejo", rng.normal(0.075, 0.04, k), rng.normal(0.015, 0.03, k))
    lojas = [f"Seminovos {c}" for c, *_ in cidades[:18]]
    seminovos = pd.DataFrame(dict(
        venda_id=[f"SN{i:06d}" for i in range(1, k + 1)], placa=vend.placa, modelo=vend.modelo, grupo_id=vend.grupo_id,
        data_venda=dv.dt.date, canal=canal_s, loja=np.where(canal_s == "Varejo", rng.choice(lojas, k), "Leilão/atacado"),
        km_venda=(meses * 30.4 * rng.uniform(70, 130, k)).round(0), meses_de_uso=meses.round(1),
        valor_contabil=contabil, preco_venda=(contabil * (1 + margem)).round(-1)))
    salvar(seminovos, "vendas_seminovos", "Venda de carros desmobilizados da frota (seminovos) no varejo e no atacado: preço de venda, valor contábil, km e meses de uso. Dados fictícios.")

    # ---- gestão de frotas (terceirização para empresas)
    pj = clientes[clientes.segmento == "Gestão de Frotas"].sample(700, random_state=3).reset_index(drop=True)
    ini = INICIO - pd.Timedelta(days=900) + pd.to_timedelta(rng.integers(0, 1500, 700), "D")
    prazo = rng.choice([24, 36, 48], 700, p=[0.3, 0.5, 0.2])
    fim = ini + pd.to_timedelta(prazo * 30.4, "D")
    frota_ct = pd.DataFrame(dict(
        contrato_frota_id=[f"GF{i:05d}" for i in range(1, 701)], cliente_id=pj.cliente_id, data_inicio=ini.date, prazo_meses=prazo,
        qtd_veiculos=np.clip(rng.lognormal(2.6, 0.9, 700).round(), 2, 600).astype(int),
        mensalidade_por_veiculo=rng.uniform(2100, 4800, 700).round(2),
        status=np.where(fim < pd.Timestamp(HOJE), "Encerrado", "Ativo")))
    salvar(frota_ct, "contratos_frota", "Contratos de gestão de frotas (terceirização de veículos para empresas): prazo, quantidade de veículos e mensalidade por veículo. Dados fictícios.")

# COMMAND ----------

# MAGIC %md ## Parte 2 · Camada semântica
# MAGIC Descrições de tabelas e colunas, chaves primárias/estrangeiras e máscara de dados pessoais: é daqui que a ontologia e o Genie entendem **o que é cada coisa e como as tabelas se ligam**.

# COMMAND ----------

def comentar_colunas(tabela, cols):
    for c, txt in cols.items():
        q(f"ALTER TABLE {FQ}.`{tabela}` ALTER COLUMN `{c}` COMMENT '{txt}'")


def pk(tabela, col):
    q(f"ALTER TABLE {FQ}.`{tabela}` ALTER COLUMN `{col}` SET NOT NULL")
    q(f"ALTER TABLE {FQ}.`{tabela}` DROP CONSTRAINT IF EXISTS pk_{tabela}")
    q(f"ALTER TABLE {FQ}.`{tabela}` ADD CONSTRAINT pk_{tabela} PRIMARY KEY (`{col}`)")


def fk(tabela, col, ref, ref_col):
    nome = f"fk_{tabela}_{col}"
    q(f"ALTER TABLE {FQ}.`{tabela}` DROP CONSTRAINT IF EXISTS {nome}")
    q(f"ALTER TABLE {FQ}.`{tabela}` ADD CONSTRAINT {nome} FOREIGN KEY (`{col}`) REFERENCES {FQ}.`{ref}` (`{ref_col}`)")


if MODO == "demo":
    PKS = [("agencias", "agencia_id"), ("grupos_carro", "grupo_id"), ("clientes", "cliente_id"), ("veiculos", "placa"), ("reservas", "reserva_id"),
                 ("contratos_locacao", "contrato_id"), ("manutencoes", "os_id"), ("vendas_seminovos", "venda_id"), ("contratos_frota", "contrato_frota_id")]
    FKS = [("veiculos", "grupo_id", "grupos_carro", "grupo_id"), ("veiculos", "agencia_id", "agencias", "agencia_id"),
                        ("reservas", "cliente_id", "clientes", "cliente_id"), ("reservas", "agencia_retirada", "agencias", "agencia_id"),
                        ("reservas", "grupo_id", "grupos_carro", "grupo_id"), ("contratos_locacao", "reserva_id", "reservas", "reserva_id"),
                        ("contratos_locacao", "cliente_id", "clientes", "cliente_id"), ("contratos_locacao", "placa", "veiculos", "placa"),
                        ("contratos_locacao", "agencia_retirada", "agencias", "agencia_id"), ("contratos_locacao", "grupo_id", "grupos_carro", "grupo_id"),
                        ("manutencoes", "placa", "veiculos", "placa"), ("vendas_seminovos", "placa", "veiculos", "placa"),
                        ("contratos_frota", "cliente_id", "clientes", "cliente_id")]
    for t, c, r, rc in FKS:  # remove as estrangeiras antes, para poder recriar as primárias (re-execução)
        q(f"ALTER TABLE {FQ}.`{t}` DROP CONSTRAINT IF EXISTS fk_{t}_{c}")
    for t, c in PKS:
        pk(t, c)
    for t, c, r, rc in FKS:
        fk(t, c, r, rc)

    comentar_colunas("contratos_locacao", {
        "receita_total": "Receita do contrato em R$: diárias + proteções + extras - descontos.",
        "valor_diarias": "Valor das diárias em R$ (já com tarifa do canal e sazonalidade, antes de proteções e extras).",
        "valor_protecoes": "Proteções contratadas (seguro do carro e de terceiros) em R$.",
        "valor_extras": "Opcionais (cadeirinha, condutor adicional, GPS) em R$.",
        "valor_desconto": "Desconto concedido em R$.", "diarias": "Quantidade de diárias cobradas.",
        "km_rodados": "Quilômetros rodados no contrato.", "canal": "Canal da reserva (App, Site, Agência, Agência de viagem, Corporativo).",
        "segmento_cliente": "Segmento do cliente no momento do contrato (Lazer, Viagem a trabalho, Motorista de aplicativo, Corporativo)."})
    comentar_colunas("reservas", {"status": "Concluída (virou contrato), Cancelada, No-show (não compareceu) ou Confirmada (retirada futura).",
                                  "dias_previstos": "Dias de locação previstos na reserva."})
    comentar_colunas("veiculos", {"status": "Alugado, Disponível, Em manutenção, Em preparação para venda ou Vendido (já desmobilizado).",
                                  "negocio": "Aluguel de Carros (diárias) ou Gestão de Frotas (veículo dedicado a um contrato com empresa).",
                                  "valor_compra": "Valor de aquisição do veículo em R$.", "km_atual": "Hodômetro atual (ou na venda, para vendidos)."})
    comentar_colunas("vendas_seminovos", {"valor_contabil": "Valor contábil (compra menos depreciação acumulada) na data da venda, em R$.",
                                          "preco_venda": "Preço de venda do seminovo em R$.", "canal": "Varejo (lojas Seminovos) ou Atacado (lojistas e leilão)."})
    comentar_colunas("clientes", {"nome": "Nome do cliente ou razão social. DADO PESSOAL (LGPD).", "documento": "CPF ou CNPJ. DADO PESSOAL (LGPD).",
                                  "email": "E-mail de contato. DADO PESSOAL (LGPD).", "nivel_fidelidade": "Nível no programa de fidelidade: Básico, Prata, Ouro ou Platinum."})
    comentar_colunas("manutencoes", {"dias_parado": "Dias em que o veículo ficou fora de operação por causa da OS.", "custo": "Custo da ordem de serviço em R$."})
    comentar_colunas("contratos_frota", {"mensalidade_por_veiculo": "Mensalidade cobrada por veículo em R$.", "qtd_veiculos": "Veículos dedicados ao contrato."})
    print("Chaves, relacionamentos e descrições aplicados.")
else:
    # Modo cliente: a IA escreve a descrição das tabelas que ainda não têm comentário.
    for t in TABELAS_CLIENTE:
        atual = q(f"DESCRIBE TABLE EXTENDED {FQ}.`{t}`").filter("col_name = 'Comment'").collect()
        if atual and (atual[0].data_type or "").strip():
            continue
        cols = ", ".join(f"{r.col_name} ({r.data_type})" for r in q(f"DESCRIBE TABLE {FQ}.`{t}`").collect() if r.col_name and not r.col_name.startswith("#"))[:3000]
        prompt = (f"Escreva em português, em no máximo 2 frases, a descrição de negócio da tabela '{t}' da Localiza (locação de veículos, frota, seminovos, gestão de frotas). "
                  f"Colunas: {cols}. Responda só com a descrição.")
        desc = q(f"SELECT ai_query('{MODELO}', {json.dumps(prompt, ensure_ascii=False)!r})").collect()[0][0].strip().replace("'", "’")
        q(f"COMMENT ON TABLE {FQ}.`{t}` IS '{desc[:900]}'")
        print(f"{t}: {desc[:120]}")

# COMMAND ----------

# MAGIC %md ### LGPD · máscara de dados pessoais
# MAGIC Nome, documento e e-mail do cliente só aparecem para quem está no grupo `localiza_pii`. Os demais veem o valor mascarado, inclusive no Genie.

# COMMAND ----------

if MODO == "demo":
    q(f"""CREATE OR REPLACE FUNCTION {FQ}.mascara_pii(valor STRING)
          RETURNS STRING
          COMMENT 'Máscara LGPD: mostra o valor só para o grupo localiza_pii.'
          RETURN CASE WHEN is_account_group_member('localiza_pii') THEN valor
                      ELSE concat(left(valor, 2), repeat('*', 6)) END""")
    for c in ["nome", "documento", "email"]:
        q(f"ALTER TABLE {FQ}.clientes ALTER COLUMN `{c}` SET MASK {FQ}.mascara_pii")
    display(q(f"SELECT cliente_id, nome, documento, email, segmento FROM {FQ}.clientes LIMIT 5"))

# COMMAND ----------

# MAGIC %md ## Parte 3 · Metric views (métricas oficiais)
# MAGIC Cada métrica é definida **uma vez** e reutilizada por Genie, dashboards e agentes. Exemplo: *Diária média = valor das diárias ÷ diárias*.

# COMMAND ----------

def metric_view(nome, comentario, yaml):
    q(f"CREATE OR REPLACE VIEW {FQ}.`{nome}` WITH METRICS LANGUAGE YAML COMMENT '{comentario}' AS $$\n{yaml}\n$$")
    print("metric view:", nome)


MVS = {}
if MODO == "demo":
    MVS["mv_locacoes"] = ("Métricas oficiais de aluguel de carros: receita, diárias, diária média, ticket e km.", f"""
version: 1.1
source: {FQN}.contratos_locacao
joins:
  - name: ag
    source: {FQN}.agencias
    on: source.agencia_retirada = ag.agencia_id
  - name: gr
    source: {FQN}.grupos_carro
    on: source.grupo_id = gr.grupo_id
dimensions:
  - name: Mês
    expr: DATE_TRUNC('MONTH', data_retirada)
  - name: Região
    expr: ag.regiao
  - name: UF
    expr: ag.uf
  - name: Agência
    expr: ag.nome
  - name: Tipo de agência
    expr: ag.tipo
  - name: Grupo de carro
    expr: gr.nome
  - name: Categoria
    expr: gr.categoria
  - name: Canal
    expr: canal
  - name: Segmento do cliente
    expr: segmento_cliente
measures:
  - name: Receita de locação
    expr: SUM(receita_total)
    synonyms: [faturamento, receita de aluguel, receita RAC]
  - name: Contratos
    expr: COUNT(1)
  - name: Diárias
    expr: SUM(diarias)
    synonyms: [diárias vendidas]
  - name: Diária média
    expr: SUM(valor_diarias) / SUM(diarias)
    synonyms: [tarifa média, preço médio da diária]
  - name: Ticket médio
    expr: SUM(receita_total) / COUNT(1)
  - name: Receita de proteções
    expr: SUM(valor_protecoes)
  - name: Km rodados
    expr: SUM(km_rodados)
""")
    MVS["mv_reservas"] = ("Métricas oficiais do funil de reservas: reservas, cancelamento, no-show e conversão.", f"""
version: 1.1
source: {FQN}.reservas
joins:
  - name: ag
    source: {FQN}.agencias
    on: source.agencia_retirada = ag.agencia_id
  - name: gr
    source: {FQN}.grupos_carro
    on: source.grupo_id = gr.grupo_id
dimensions:
  - name: Mês da retirada
    expr: DATE_TRUNC('MONTH', data_retirada_prevista)
  - name: Canal
    expr: canal
  - name: Status
    expr: status
  - name: Região
    expr: ag.regiao
  - name: Grupo de carro
    expr: gr.nome
measures:
  - name: Reservas
    expr: COUNT(1)
  - name: Reservas canceladas
    expr: COUNT_IF(status = 'Cancelada')
  - name: No-shows
    expr: COUNT_IF(status = 'No-show')
  - name: Taxa de cancelamento
    expr: COUNT_IF(status = 'Cancelada') / COUNT_IF(status <> 'Confirmada')
  - name: Taxa de no-show
    expr: COUNT_IF(status = 'No-show') / COUNT_IF(status <> 'Confirmada')
  - name: Taxa de conversão
    expr: COUNT_IF(status = 'Concluída') / COUNT_IF(status <> 'Confirmada')
    synonyms: [conversão de reservas]
""")
    MVS["mv_frota"] = ("Métricas oficiais da frota: tamanho, utilização, idade, km e valor.", f"""
version: 1.1
source: {FQN}.veiculos
filter: status <> 'Vendido'
joins:
  - name: gr
    source: {FQN}.grupos_carro
    on: source.grupo_id = gr.grupo_id
  - name: ag
    source: {FQN}.agencias
    on: source.agencia_id = ag.agencia_id
dimensions:
  - name: Negócio
    expr: negocio
  - name: Status
    expr: status
  - name: Grupo de carro
    expr: gr.nome
  - name: Montadora
    expr: montadora
  - name: Modelo
    expr: modelo
  - name: Região
    expr: ag.regiao
measures:
  - name: Frota total
    expr: COUNT(1)
    synonyms: [tamanho da frota, carros na frota]
  - name: Frota operacional
    expr: COUNT_IF(status IN ('Alugado', 'Disponível'))
  - name: Carros alugados
    expr: COUNT_IF(status = 'Alugado')
  - name: Taxa de utilização
    expr: COUNT_IF(status = 'Alugado') / COUNT_IF(status IN ('Alugado', 'Disponível'))
    synonyms: [ocupação da frota, utilização]
  - name: Carros em manutenção
    expr: COUNT_IF(status = 'Em manutenção')
  - name: Idade média (meses)
    expr: AVG(months_between(current_date(), data_compra))
  - name: Km médio
    expr: AVG(km_atual)
  - name: Valor da frota
    expr: SUM(valor_compra)
""")
    MVS["mv_manutencao"] = ("Métricas oficiais de manutenção: ordens de serviço, custo e dias parados.", f"""
version: 1.1
source: {FQN}.manutencoes
joins:
  - name: gr
    source: {FQN}.grupos_carro
    on: source.grupo_id = gr.grupo_id
dimensions:
  - name: Mês
    expr: DATE_TRUNC('MONTH', data_entrada)
  - name: Tipo de manutenção
    expr: tipo
  - name: Oficina
    expr: oficina
  - name: Negócio
    expr: negocio
  - name: Grupo de carro
    expr: gr.nome
measures:
  - name: Ordens de serviço
    expr: COUNT(1)
  - name: Custo de manutenção
    expr: SUM(custo)
  - name: Custo médio por OS
    expr: AVG(custo)
  - name: Dias parados
    expr: SUM(dias_parado)
    synonyms: [carro parado, indisponibilidade]
""")
    MVS["mv_seminovos"] = ("Métricas oficiais de seminovos: carros vendidos, receita, preço médio e margem.", f"""
version: 1.1
source: {FQN}.vendas_seminovos
joins:
  - name: gr
    source: {FQN}.grupos_carro
    on: source.grupo_id = gr.grupo_id
dimensions:
  - name: Mês
    expr: DATE_TRUNC('MONTH', data_venda)
  - name: Canal
    expr: canal
  - name: Loja
    expr: loja
  - name: Modelo
    expr: modelo
  - name: Grupo de carro
    expr: gr.nome
measures:
  - name: Carros vendidos
    expr: COUNT(1)
    synonyms: [desmobilização, carros desmobilizados]
  - name: Receita de seminovos
    expr: SUM(preco_venda)
  - name: Preço médio de venda
    expr: AVG(preco_venda)
  - name: Margem de venda
    expr: SUM(preco_venda - valor_contabil)
  - name: Margem de venda %
    expr: SUM(preco_venda - valor_contabil) / SUM(valor_contabil)
    synonyms: [margem seminovos]
  - name: Km médio na venda
    expr: AVG(km_venda)
""")
    for nome, (com, y) in MVS.items():
        metric_view(nome, com, y)
    display(q(f"SELECT `Região`, MEASURE(`Receita de locação`) AS receita, MEASURE(`Diária média`) AS diaria_media FROM {FQ}.mv_locacoes GROUP BY ALL ORDER BY receita DESC"))
else:
    # Modo cliente: a IA propõe uma metric view por tabela com colunas numéricas; as que não validam são puladas.
    NUM = ("int", "bigint", "double", "float", "decimal", "smallint", "long")
    for t in TABELAS_CLIENTE[:10]:
        cols = [(r.col_name, r.data_type) for r in q(f"DESCRIBE TABLE {FQ}.`{t}`").collect() if r.col_name and not r.col_name.startswith("#")]
        if not any(d.lower().startswith(NUM) for _, d in cols):
            continue
        prompt = (f"Gere o YAML de uma metric view do Databricks (version: 1.1) para a tabela {FQN}.{t}. Colunas: {cols}. "
                  "Use 'source:', 3 a 6 'dimensions' e 3 a 6 'measures' (name e expr; nomes de negócio em português; sem joins; só colunas existentes). "
                  "Responda SÓ com o YAML, sem cercas de código.")
        y = q(f"SELECT ai_query('{MODELO}', {json.dumps(prompt, ensure_ascii=False)!r})").collect()[0][0]
        y = re.sub(r"^```[a-z]*|```$", "", y.strip(), flags=re.M).strip()
        try:
            metric_view(f"mv_{t}"[:60], f"Métricas propostas por IA para {t} (revisar).", y)
            MVS[f"mv_{t}"[:60]] = ("proposta por IA", y)
        except Exception as e:
            print(f"pulada mv_{t}: {str(e)[:150]}")

# COMMAND ----------

# MAGIC %md ## Parte 4 · Ontologia
# MAGIC ### 4.1 Domínio, subdomínios, tags e certificação
# MAGIC - **Domínio** = área de negócio no Unity Ontology, ligado a uma **tag governada** do Unity Catalog.
# MAGIC - **Subdomínio** = `Domínio/Área`, com responsáveis (stewards) próprios.
# MAGIC - Todo ativo com a tag entra no domínio. A tag `system.certification_status = certified` marca as fontes oficiais.

# COMMAND ----------

SUBDOMINIOS = {}  # tag -> (domain_id, subtítulo, descrição, ativos)
if MODO == "demo":
    SUBDOMINIOS = {
        f"{DOM}/Aluguel e Clientes": (f"{DOM_ID}-aluguel", "Reservas, contratos, diárias, canais, agências, clientes e gestão de frotas",
                                      "Aluguel de carros (reservas, contratos de locação, grupos de carro e agências), cadastro de clientes PF/PJ com dados pessoais "
                                      "mascarados e contratos de gestão de frotas. Métricas oficiais em mv_locacoes e mv_reservas.",
                                      ["reservas", "contratos_locacao", "grupos_carro", "agencias", "clientes", "contratos_frota", "mv_locacoes", "mv_reservas"]),
        f"{DOM}/Frota e Seminovos": (f"{DOM_ID}-frota", "Frota, utilização, manutenção, carros parados, desmobilização e margem",
                                     "Ciclo de vida do carro: compra, utilização, manutenção e venda como seminovo (varejo e atacado). "
                                     "Métricas oficiais em mv_frota, mv_manutencao e mv_seminovos.",
                                     ["veiculos", "manutencoes", "vendas_seminovos", "mv_frota", "mv_manutencao", "mv_seminovos"]),
    }
ATIVOS_TODOS = [a for v in SUBDOMINIOS.values() for a in v[3]] if MODO == "demo" else TABELAS_CLIENTE


def tag_policy(chave, descricao):
    r = api("POST", "/api/2.1/tag-policies", body={"tag_key": chave, "description": descricao}, ok_erros=("ALREADY_EXISTS", "already exists"))
    print(("tag criada: " if r is not None else "tag já existia: ") + chave)


def dominio(chave, dom_id, subtitulo, descricao, pai=None):
    atual = api("GET", f"/api/2.0/domains/{dom_id}", ok_erros=("NOT_FOUND", "does not exist"))
    body = {"tag_key": chave, "subtitle": subtitulo[:280], "description": descricao[:4096]}
    if pai:
        body["parent_domain_id"] = pai
    if atual:
        print("domínio já existia:", dom_id)
        return True
    try:
        import requests  # chamada direta (sem novas tentativas): a API responde 429 quando o limite de domínios da conta é atingido
        r = requests.post(f"{HOST}/api/2.0/domains", params={"domain_id": dom_id}, json=body, headers=w.config.authenticate(), timeout=60)
        if r.status_code >= 300:
            raise RuntimeError(r.text[:400])
        print("domínio criado:", dom_id)
        return True
    except Exception as e:
        msg = str(e)
        if "maximum allowed number of domains" in msg or "RESOURCE_EXHAUSTED" in msg or "Timed out" in msg:
            msg = "a conta atingiu o limite de domínios do Unity Ontology (apague domínios sem uso em Discover → Ontology)"
        print(f"⚠️ domínio {dom_id} não criado: {msg[:300]}")
        return False


tag_policy(DOM, f"Domínio {DOM}: locação de veículos, frota, seminovos e gestão de frotas.")
DOMINIO_OK = dominio(DOM, DOM_ID, "Aluguel de carros, frota, seminovos e gestão de frotas",
               f"Domínio de negócio da {DOM} no Unity Ontology. Fonte: {FQN}. Reúne aluguel de carros, frota e manutenção, seminovos, clientes e gestão de frotas, "
               "com métricas oficiais (metric views), glossário (Pages) e o agente Genie do domínio.")
if not DOMINIO_OK:
    print("→ Sigo assim mesmo: os ativos recebem a tag governada (entram no domínio assim que ele existir); Pages ficam para depois.")

tag_do_ativo = {}
for chave, (sid, sub, desc, ativos) in SUBDOMINIOS.items():
    tag_policy(chave, desc)
    ok = DOMINIO_OK and dominio(chave, sid, sub, desc, pai=DOM_ID)
    for a in ativos:
        tag_do_ativo[a] = chave if ok else DOM  # se o subdomínio falhar, o ativo fica no domínio principal
for a in ATIVOS_TODOS:
    tag_do_ativo.setdefault(a, DOM)

q(f"ALTER SCHEMA {FQ} SET TAGS ('{DOM}' = '')")
for a, chave in tag_do_ativo.items():
    tipo = "VIEW" if a.startswith("mv_") else "TABLE"
    q(f"ALTER {tipo} {FQ}.`{a}` SET TAGS ('{chave}' = '')")
print(f"{len(tag_do_ativo)} ativos tagueados.")

# certificação: metric views e tabelas-fato são as fontes oficiais
CERTIFICAR = list(MVS) + ["contratos_locacao", "reservas", "veiculos", "vendas_seminovos"] if MODO == "demo" else []
for a in CERTIFICAR:
    q(f"ALTER {'VIEW' if a.startswith('mv_') else 'TABLE'} {FQ}.`{a}` SET TAGS ('system.certification_status' = 'certified')")
print("certificados:", ", ".join(CERTIFICAR) or "—")

# COMMAND ----------

# MAGIC %md ### 4.2 Glossário (Pages) e fila de revisão
# MAGIC - **Pages publicadas** guardam a definição oficial de cada termo, com sinônimos. É o que o Genie e os agentes consultam para entender "ocupação", "diária média" ou "desmobilização".
# MAGIC - **Rascunhos** caem na **Review queue**: agentes (ou a IA, no modo cliente) propõem, e o dono do domínio revisa e publica.

# COMMAND ----------

DOMAIN_NAME = f"domains/{DOM_ID}"


def pages_existentes():
    out, tok = {}, None
    while True:
        qp = {"page_size": 100, "filter": f'domain="{DOMAIN_NAME}"'}
        if tok:
            qp["page_token"] = tok
        r = api("GET", "/api/2.0/knowledge/pages", query=qp)
        for p in r.get("pages", []):
            if p.get("domain") == DOMAIN_NAME:
                out[p["display_name"]] = p["name"]
        tok = r.get("next_page_token")
        if not tok:
            return out


def salvar_page(nome, descricao, sinonimos, corpo, estado="PUBLISHED"):
    body = {"domain": DOMAIN_NAME, "display_name": nome, "description": descricao, "synonyms": sinonimos, "body": corpo, "state": estado}
    if nome in EXISTENTES:
        if estado == "DRAFT":
            print("rascunho já existe:", nome)
            return
        api("PATCH", f"/api/2.0/knowledge/{EXISTENTES[nome]}", body=body, query={"update_mask": "description,synonyms,body,state"})
        print("atualizada:", nome)
    else:
        api("POST", "/api/2.0/knowledge/pages", body=body)
        print(("rascunho: " if estado == "DRAFT" else "publicada: ") + nome)


EXISTENTES = pages_existentes() if DOMINIO_OK else {}

PAGES = []
RASCUNHOS = []
if MODO == "demo":
    PAGES = [
        (f"{DOM} · como responder perguntas", "Mapa das fontes oficiais, junções e regras do domínio.", ["modelo de dados", "fontes oficiais"], f"""## Fontes oficiais
| Pergunta sobre | Use | Medidas principais |
|---|---|---|
| Receita, diárias, ticket | `{FQN}.mv_locacoes` | Receita de locação, Diária média, Ticket médio |
| Reservas, cancelamento, no-show | `{FQN}.mv_reservas` | Reservas, Taxa de cancelamento, Taxa de conversão |
| Frota e utilização | `{FQN}.mv_frota` | Frota total, Frota operacional, Taxa de utilização |
| Manutenção | `{FQN}.mv_manutencao` | Custo de manutenção, Dias parados |
| Seminovos | `{FQN}.mv_seminovos` | Carros vendidos, Margem de venda % |

## Junções
`reservas` → `contratos_locacao` (`reserva_id`) · `contratos_locacao`/`manutencoes`/`vendas_seminovos` → `veiculos` (`placa`) · tudo → `grupos_carro` (`grupo_id`) e `agencias` (`agencia_id`) · `clientes` (`cliente_id`).

## Regras
- Prefira as metric views (`MEASURE()`) a somar colunas.
- Nome, documento e e-mail de clientes são dados pessoais mascarados: agregue por segmento, UF ou nível de fidelidade.
- Dados fictícios de demonstração."""),
        ("Receita de locação", "Receita dos contratos de aluguel de carros.", ["faturamento", "receita RAC", "receita de aluguel"], f"""**Receita de locação** = soma de `receita_total` em `{FQN}.contratos_locacao`.

`receita_total = valor_diarias + valor_protecoes + valor_extras − valor_desconto`

- Medida oficial: `MEASURE(\\`Receita de locação\\`)` em `mv_locacoes`.
- Não inclui gestão de frotas (mensalidades) nem venda de seminovos."""),
        ("Diária média", "Preço médio cobrado por diária de locação.", ["tarifa média", "preço da diária", "average daily rate"], f"""**Diária média** = `SUM(valor_diarias) / SUM(diarias)` em `{FQN}.contratos_locacao`.

- Considera só o valor das diárias (sem proteções, extras e descontos).
- Medida oficial: `MEASURE(\\`Diária média\\`)` em `mv_locacoes`.
- Cai em locações longas (≥ 15 dias) e no canal Corporativo, que têm tarifa menor."""),
        ("Taxa de utilização da frota", "Percentual da frota operacional que está alugada.", ["ocupação", "ocupação da frota", "utilização"], f"""**Taxa de utilização** = carros com status **Alugado** ÷ **frota operacional** (Alugado + Disponível).

- Medida oficial: `MEASURE(\\`Taxa de utilização\\`)` em `mv_frota` (foto do status atual).
- Carros em manutenção, em preparação para venda ou vendidos **não** entram no denominador.
- Gestão de Frotas costuma ficar acima de 90% (carros dedicados a contratos)."""),
        ("Grupo de carro", "Categoria do carro oferecida ao cliente na reserva.", ["categoria", "grupo", "classe do carro"], f"""O cliente reserva um **grupo** (ex.: *Grupo B · Compacto*), não um modelo específico. Dimensão: `{FQN}.grupos_carro`.

| Grupo | Categoria | Exemplos |
|---|---|---|
| A | Econômico | Mobi, Kwid |
| B / C | Compacto (C = automático) | Argo, HB20, Onix, Polo |
| F | Sedã | Onix Plus, Virtus, Versa |
| G / H | SUV | Pulse, T-Cross, Creta, Compass |
| K | Executivo | Corolla, Civic |
| P / U | Picape / Utilitário | Strada, Toro, Hilux, Master |
| X | Elétrico | Dolphin, Song Plus |"""),
        ("Cancelamento e no-show", "Como medir reservas que não viraram contrato.", ["no show", "não comparecimento", "cancelamento"], f"""- **Cancelada**: o cliente cancelou antes da retirada.
- **No-show**: o cliente não cancelou e não compareceu.
- **Taxa de cancelamento / no-show** = reservas no status ÷ reservas já decididas (exclui **Confirmada**, que é retirada futura).
- Medidas oficiais em `mv_reservas`."""),
        ("Desmobilização e margem de seminovos", "Venda dos carros que saem da frota.", ["desmobilização", "seminovos", "margem de venda", "venda de frota"], f"""Depois de ~14 a 30 meses de uso o carro é **desmobilizado** e vendido no **varejo** (lojas Seminovos) ou no **atacado** (lojistas e leilão).

- **Margem de venda** = `preco_venda − valor_contabil` (valor contábil = compra − depreciação).
- **Margem de venda %** = margem ÷ valor contábil (`mv_seminovos`).
- O varejo tem margem maior; o atacado gira mais rápido."""),
        ("Gestão de Frotas", "Terceirização de veículos para empresas.", ["terceirização de frota", "frota corporativa", "GTF"], f"""Contratos de 24 a 48 meses em que a empresa cliente usa carros dedicados, pagando **mensalidade por veículo** (`{FQN}.contratos_frota`).

- Receita mensal recorrente = `qtd_veiculos × mensalidade_por_veiculo` dos contratos **Ativos**.
- Os carros ficam em `veiculos` com `negocio = 'Gestão de Frotas'`."""),
        ("Dias parados", "Tempo em que o carro fica fora de operação por manutenção.", ["carro parado", "indisponibilidade", "downtime"], f"""**Dias parados** = soma de `dias_parado` das ordens de serviço (`mv_manutencao`).

Sinistro e funilaria param o carro por mais tempo; preventiva costuma levar 1 a 2 dias. Dia parado é diária que deixa de ser vendida."""),
        ("LGPD · dados de clientes", "Como os dados pessoais são protegidos.", ["LGPD", "dado pessoal", "privacidade", "mascaramento"], f"""`nome`, `documento` (CPF/CNPJ) e `email` de `{FQN}.clientes` têm **column mask**: só o grupo `localiza_pii` vê o valor completo.

Não exporte listas de clientes; responda com agregações (segmento, UF, nível de fidelidade)."""),
    ]
    RASCUNHOS = [
        ("Cliente recorrente", "Proposta de definição (rascunho de agente).", ["cliente fiel", "recorrência"],
         "**Proposta:** cliente com **3 ou mais contratos** de locação nos últimos 12 meses.\n\n_Rascunho criado por agente a partir de perguntas frequentes. Revise o corte (3 contratos?) e publique._"),
        ("Receita por carro disponível (RevPAC)", "Proposta de indicador (rascunho de agente).", ["RevPAC", "receita por carro"],
         "**Proposta:** receita de locação do mês ÷ frota operacional média do mês.\n\n_Rascunho: falta decidir se carros em manutenção entram no denominador._"),
        ("Depreciação mensal", "Proposta de definição (rascunho de agente).", ["depreciação", "perda de valor"],
         "**Proposta:** (valor de compra − valor contábil na venda) ÷ meses de uso, por grupo de carro.\n\n_Rascunho gerado a partir de `vendas_seminovos`; validar com Finanças._"),
    ]
else:
    # Modo cliente: a IA propõe termos do glossário como RASCUNHO para revisão.
    meta = []
    for t in TABELAS_CLIENTE[:25]:
        com = q(f"DESCRIBE TABLE EXTENDED {FQ}.`{t}`").filter("col_name = 'Comment'").collect()
        cols = ", ".join(r.col_name for r in q(f"DESCRIBE TABLE {FQ}.`{t}`").collect() if r.col_name and not r.col_name.startswith("#"))
        meta.append(f"- {t}: {(com[0].data_type if com else '')} | colunas: {cols[:600]}")
    prompt = ("Você é um analista de dados da Localiza (locação de veículos, frota, seminovos, gestão de frotas). A partir das tabelas abaixo, proponha de 6 a 10 termos "
              "de glossário de negócio (indicadores ou conceitos). Responda SÓ com JSON: lista de objetos {\"nome\",\"descricao\",\"sinonimos\":[...],\"definicao_markdown\"}. "
              "A definição deve citar tabela e colunas e a fórmula.\n\n" + "\n".join(meta))
    bruto = q(f"SELECT ai_query('{MODELO}', {json.dumps(prompt, ensure_ascii=False)!r})").collect()[0][0]
    termos = json.loads(re.search(r"\[.*\]", bruto, re.S).group(0))
    RASCUNHOS = [(t["nome"], t.get("descricao", ""), t.get("sinonimos", []), t.get("definicao_markdown", "") + "\n\n_Proposto por IA a partir dos metadados. Revise e publique._")
                 for t in termos]

if DOMINIO_OK:
    for p in PAGES:
        salvar_page(*p)
    for p in RASCUNHOS:
        salvar_page(*p, estado="DRAFT")
else:
    print("⚠️ Pages não criadas: o domínio não existe (limite de domínios da conta).")

# índice do glossário (lido pelo app; o conteúdo de cada Page vem ao vivo pelo MCP)
if DOMINIO_OK:
    idx, tok = [], None
    while True:
        qp = {"page_size": 100, "filter": f'domain="{DOMAIN_NAME}"'}
        if tok:
            qp["page_token"] = tok
        r = api("GET", "/api/2.0/knowledge/pages", query=qp)
        for x in r.get("pages", []):
            if x.get("domain") != DOMAIN_NAME:
                continue
            x = api("GET", f"/api/2.0/knowledge/{x['name']}") or x  # a listagem não traz descrição, sinônimos e corpo
            idx.append((x["name"], x.get("display_name", ""), x.get("description", ""), list(x.get("synonyms") or []), x.get("state", ""), DOM, x.get("body", "")))
        tok = r.get("next_page_token")
        if not tok:
            break
    (spark.createDataFrame(idx, "name string, titulo string, descricao string, sinonimos array<string>, estado string, dominio string, corpo string")
     .writeTo(f"{FQN}.ontologia_glossario").createOrReplace())
    q(f"COMMENT ON TABLE {FQ}.ontologia_glossario IS 'Índice das Pages do domínio {DOM} no Unity Ontology (gerado pelo notebook; usado pelo app).'")
    print(f"índice do glossário: {len(idx)} Pages")

# COMMAND ----------

# MAGIC %md ## Parte 5 · Genie (agente do domínio)
# MAGIC Cria (ou atualiza) um Genie que usa as métricas oficiais, coloca no domínio com a tag e certifica.

# COMMAND ----------

n_id = iter(range(1, 9999))
nid = lambda pfx: f"{pfx}{next(n_id):030d}"

if MODO == "demo":
    tabelas_genie = sorted(["agencias", "clientes", "contratos_frota", "contratos_locacao", "grupos_carro", "manutencoes", "reservas", "veiculos", "vendas_seminovos"])
    perguntas = ["Qual a receita de locação e a diária média por região nos últimos 12 meses?",
                 "Qual a taxa de utilização da frota por grupo de carro?",
                 "Como evoluiu a taxa de no-show por canal mês a mês?",
                 "Qual a margem de venda de seminovos no varejo e no atacado?",
                 "Quais tipos de manutenção mais deixam carros parados?",
                 "Quanto a gestão de frotas fatura por mês com os contratos ativos?"]
    instrucoes = ("Você responde sobre a Localiza (dados fictícios): aluguel de carros, frota, manutenção, seminovos e gestão de frotas.\n"
                  f"Use as metric views de {FQN} com MEASURE(): mv_locacoes (receita, diárias, diária média), mv_reservas (cancelamento, no-show, conversão), "
                  "mv_frota (frota, utilização), mv_manutencao (custo, dias parados), mv_seminovos (vendidos, margem).\n"
                  "Taxa de utilização = alugados ÷ (alugados + disponíveis). 'Últimos 12 meses' = data >= add_months(current_date(), -12).\n"
                  "Nunca liste nome, documento ou e-mail de clientes (dados pessoais mascarados); agregue.")
    sqls = [("Receita e diária média por região",
             f"SELECT `Região`, MEASURE(`Receita de locação`) AS receita, MEASURE(`Diária média`) AS diaria_media\nFROM {FQN}.mv_locacoes\nGROUP BY ALL ORDER BY receita DESC"),
            ("Utilização da frota por grupo",
             f"SELECT `Grupo de carro`, MEASURE(`Frota operacional`) AS frota_operacional, MEASURE(`Taxa de utilização`) AS utilizacao\nFROM {FQN}.mv_frota\nWHERE `Negócio` = 'Aluguel de Carros'\nGROUP BY ALL ORDER BY utilizacao DESC")]
    metricas = sorted(MVS)
else:
    tabelas_genie = sorted(TABELAS_CLIENTE)[:25]
    perguntas = ["Quais são os principais indicadores disponíveis?", "Mostre a evolução mensal do principal indicador."]
    instrucoes = f"Você responde sobre os dados da {DOM} em {FQN}. Use as definições do domínio {DOM} no Unity Ontology."
    sqls, metricas = [], []

space = {"version": 2,
         "config": {"sample_questions": [{"id": nid("10"), "question": [p]} for p in perguntas]},
         "data_sources": {"tables": [{"identifier": f"{FQN}.{t}"} for t in tabelas_genie],
                          **({"metric_views": [{"identifier": f"{FQN}.{m}"} for m in metricas]} if metricas else {})},
         "instructions": {"text_instructions": [{"id": nid("30"), "content": [instrucoes]}],
                          "example_question_sqls": [{"id": nid("40"), "question": [p], "sql": [s]} for p, s in sqls]}}

TITULO = f"{DOM} · Aluguel, Frota e Seminovos"
existente = next((s for s in (api("GET", "/api/2.0/genie/spaces", query={"page_size": 100}).get("spaces") or []) if s.get("title") == TITULO), None)
body = {"serialized_space": json.dumps(space, ensure_ascii=False), "warehouse_id": WH, "title": TITULO,
        "description": f"Agente do domínio {DOM} no Unity Ontology: métricas oficiais de aluguel de carros, frota, manutenção e seminovos."}
if existente:
    GENIE_ID = existente["space_id"]
    api("PATCH", f"/api/2.0/genie/spaces/{GENIE_ID}", body=body)
    print("Genie atualizado:", GENIE_ID)
else:
    GENIE_ID = api("POST", "/api/2.0/genie/spaces", body=body)["space_id"]
    print("Genie criado:", GENIE_ID)

for chave, valor in [(DOM, None), ("system.certification_status", "certified")]:
    b = {"entity_type": "geniespaces", "entity_id": GENIE_ID, "tag_key": chave}
    if valor:
        b["tag_value"] = valor
    api("POST", "/api/2.0/entity-tag-assignments", body=b, ok_erros=("ALREADY_EXISTS", "already exists"))
print("Genie no domínio e certificado.")

# COMMAND ----------

# MAGIC %md ## Parte 6 · App
# MAGIC Publica o app **Localiza · Pergunte aos dados** (pasta `app/`, ao lado desta pasta `notebooks/`): a pergunta vai ao **Genie One pelo MCP** (`genie_ask` → `genie_poll_response` → `genie_get_query_result`), que usa as Pages e metric views do domínio. Em ~2 s aparecem as definições oficiais (`ontology_search`) e, ao final, a resposta com tabela e gráfico. Roda com a identidade de quem usa (OBO).

# COMMAND ----------

from databricks.sdk.service.workspace import ImportFormat

_nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
_nb = _nb[len("/Workspace"):] if _nb.startswith("/Workspace") else _nb
assert "/notebooks/" in _nb, "Mantenha a estrutura da pasta: <raiz>/notebooks (este notebook), <raiz>/app e <raiz>/mcp."
RAIZ = _nb.rsplit("/notebooks/", 1)[0]

ENV_APP = f"""env:
  - name: LZ_CATALOGO
    value: "{CAT}"
  - name: LZ_SCHEMA
    value: "{SCH}"
  - name: LZ_DOMINIO
    value: "{DOM}"
  - name: LZ_DOMINIO_ID
    value: "{DOM_ID}"
  - name: LZ_MODELO
    value: "{MODELO}"
  - name: LZ_WAREHOUSE_ID
    valueFrom: sql-warehouse
  - name: LZ_GENIE_SPACE_ID
    valueFrom: genie-space
"""


def publicar_app(nome, pasta, descricao, escopos):
    """Cria/atualiza um Databricks App a partir de <raiz>/<pasta>, com warehouse e Genie como recursos; devolve a URL."""
    src = f"{RAIZ}/{pasta}"
    w.workspace.get_status(src + "/app.py")  # erro claro se a pasta não estiver lá
    yaml_app = 'command: ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]\n' + ENV_APP
    w.workspace.upload(src + "/app.yaml", yaml_app.encode(), format=ImportFormat.AUTO, overwrite=True)
    spec = {"name": nome, "description": descricao,
            "resources": [{"name": "sql-warehouse", "sql_warehouse": {"id": WH, "permission": "CAN_USE"}},
                          {"name": "genie-space", "genie_space": {"name": TITULO, "space_id": GENIE_ID, "permission": "CAN_RUN"}}],
            "user_api_scopes": escopos}
    if api("GET", f"/api/2.0/apps/{nome}", ok_erros=("NOT_FOUND", "does not exist")):
        api("PATCH", f"/api/2.0/apps/{nome}", body=spec)
        print("app atualizado:", nome)
    else:
        api("POST", "/api/2.0/apps", body=spec)
        print("app criado:", nome, "(subindo a computação, leva ~2-4 min)")
    for _ in range(90):
        st = api("GET", f"/api/2.0/apps/{nome}")
        estado = (st.get("compute_status") or {}).get("state")
        if estado == "ACTIVE":
            break
        if estado in ("STOPPED", "ERROR"):
            api("POST", f"/api/2.0/apps/{nome}/start", body={})
        time.sleep(10)
    sp = st.get("service_principal_client_id")
    if sp:  # o service principal do app lê o schema como plano B
        q(f"GRANT USE CATALOG ON CATALOG `{CAT}` TO `{sp}`")
        q(f"GRANT USE SCHEMA, SELECT, EXECUTE ON SCHEMA {FQ} TO `{sp}`")
    dep = api("POST", f"/api/2.0/apps/{nome}/deployments", body={"source_code_path": "/Workspace" + src, "mode": "SNAPSHOT"})
    for _ in range(90):
        d = api("GET", f"/api/2.0/apps/{nome}/deployments/{dep['deployment_id']}")
        est = (d.get("status") or {}).get("state")
        if est in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(10)
    assert est == "SUCCEEDED", f"Deploy do app {nome} falhou: {d.get('status')}"
    return api("GET", f"/api/2.0/apps/{nome}").get("url")


APP_URL = None
if CRIAR_APP:
    APP_URL = publicar_app(APP, "app", f"{DOM} · Pergunte aos dados: Genie One via MCP + Unity Ontology",
                           ["sql", "dashboards.genie", "serving.serving-endpoints", "ai-gateway",
                            "catalog.catalogs:read", "catalog.schemas:read", "catalog.tables:read"])
    displayHTML(f'<b>App publicado:</b> <a href="{APP_URL}" target="_blank">{APP_URL}</a>')

# COMMAND ----------

# MAGIC %md ## Parte 7 · MCP
# MAGIC ### 7.1 MCP gerenciado do Genie One (Unity Ontology)
# MAGIC A mesma ontologia fica disponível para **qualquer agente** (Claude, Cursor, agentes próprios) pelo servidor MCP gerenciado do **Genie One**, com as ferramentas `ontology_search`, `ontology_get_asset_info`, `ontology_list_domains`, `ontology_create_page` e `genie_ask`. Cada chamada respeita as permissões de quem chama.

# COMMAND ----------

import asyncio, concurrent.futures
from mcp.client.session import ClientSession
try:  # mcp 1.x
    from mcp.client.streamable_http import streamablehttp_client as _shc

    def abrir_mcp(url, headers):
        return _shc(url, headers=headers, timeout=60)
except ImportError:  # mcp 2.x
    from mcp.client.streamable_http import create_mcp_http_client, streamable_http_client as _shc

    def abrir_mcp(url, headers):
        return _shc(url, http_client=create_mcp_http_client(headers=headers))

MCP_URL = f"{HOST}/ai-gateway/mcp-services/system.ai.genie_one_mcp?o={WS_ID}"


async def _demo_mcp():
    async with abrir_mcp(MCP_URL, w.config.authenticate()) as (r, wr, *_):
        async with ClientSession(r, wr) as s:
            await s.initialize()
            tools = {t.name: t for t in (await s.list_tools()).tools}
            print("Ferramentas do MCP:", ", ".join(sorted(tools)))
            out = {}
            if "ontology_search" in tools:
                pergunta = "O que é taxa de utilização da frota?"
                res = await s.call_tool("ontology_search", {"user_question": pergunta, "search_query": "taxa de utilização da frota", "max_results": 6})
                out["ontology_search"] = res.structuredContent or " ".join(getattr(c, "text", "") for c in res.content or [])
            if "ontology_list_domains" in tools:
                res = await s.call_tool("ontology_list_domains", {})
                out["ontology_list_domains"] = res.structuredContent or " ".join(getattr(c, "text", "") for c in res.content or [])
            return out


try:
    resultado_mcp = concurrent.futures.ThreadPoolExecutor(1).submit(asyncio.run, _demo_mcp()).result(timeout=180)
    for k, v in resultado_mcp.items():
        print(f"\n== {k} ==\n" + json.dumps(v, ensure_ascii=False, indent=1)[:2500])
except Exception as e:
    print("MCP indisponível para este usuário:", str(e)[:300],
          "\nVerifique EXECUTE em system.ai.genie_one_mcp, USE CATALOG em system e USE SCHEMA em system.ai.")

print(f"""\nPara usar em Claude/Cursor (config MCP):
{{"mcpServers": {{"localiza-ontologia": {{"url": "{MCP_URL}", "headers": {{"Authorization": "Bearer <token OAuth do usuário>"}}}}}}}}""")

# COMMAND ----------

# MAGIC %md ### 7.2 MCP próprio: 🔎 Detetive de Carros (hospedado num Databricks App)
# MAGIC O app **`mcp-<nome>`** (pasta `mcp/`) é um MCP de **busca**: a pessoa descreve o que precisa (ou manda a **foto** de um carro) e o Detetive
# MAGIC devolve um **laudo** (categoria, câmbio, pessoas, orçamento, cidade, dias, alugar ou comprar) + **grupos equivalentes para alugar**, **disponibilidade
# MAGIC por agência**, **cotação** e **seminovos parecidos à venda**. Ferramentas: `investigar_descricao`, `investigar_imagem`, `disponibilidade`,
# MAGIC `cotar_aluguel` e `buscar_seminovos`. Tudo roda com a identidade de quem chama. Apps com nome começando em `mcp-` aparecem como MCP
# MAGIC personalizado no **AI Playground** (Tools → Add tools → MCP Servers → Custom MCP Server).

# COMMAND ----------

MCP_APP = f"mcp-{APP}" if not APP.startswith("mcp-") else APP
MCP_APP_URL = None
if CRIAR_APP:
    MCP_APP_URL = publicar_app(MCP_APP, "mcp", f"Detetive de Carros da {DOM} (MCP): busca por descrição ou foto, aluguel, disponibilidade e seminovos",
                               ["sql", "serving.serving-endpoints", "catalog.catalogs:read", "catalog.schemas:read", "catalog.tables:read"])
    print("Endpoint MCP:", MCP_APP_URL + "/mcp")


async def _testar_mcp_proprio():
    async with abrir_mcp(MCP_APP_URL + "/mcp", w.config.authenticate()) as (r, wr, *_):
        async with ClientSession(r, wr) as s:
            await s.initialize()
            print("Ferramentas:", ", ".join(t.name for t in (await s.list_tools()).tools))
            res = await s.call_tool("investigar_descricao", {"pedido": "SUV automático para 5 pessoas em Belo Horizonte por 7 dias, até R$ 250 a diária"})
            return res.structuredContent or [getattr(c, "text", "") for c in res.content or []]


if MCP_APP_URL:
    try:
        print(json.dumps(concurrent.futures.ThreadPoolExecutor(1).submit(asyncio.run, _testar_mcp_proprio()).result(timeout=180), ensure_ascii=False, indent=1)[:2000])
    except Exception as e:
        print("Teste a partir do notebook não autenticou no app (normal: apps exigem token OAuth de usuário).",
              "Teste no AI Playground ou no Claude/Cursor.", str(e)[:200])
    print(f"""\nConfig MCP (Claude/Cursor): {{"mcpServers": {{"detetive-carros-localiza": {{"url": "{MCP_APP_URL}/mcp"}}}}}}""")
    print("No AI Playground, peça por exemplo: 'Quero comprar um compacto até 70 mil com menos de 60 mil km em SP' ou anexe a foto de um carro.")

# COMMAND ----------

# MAGIC %md ## Parte 8 · Resumo

# COMMAND ----------

n_pages = len(pages_existentes()) if DOMINIO_OK else 0
displayHTML(f"""
<h3>Pronto: domínio <b>{DOM}</b> no Unity Ontology</h3>
<ul>
<li>Ativos no domínio: <b>{len(tag_do_ativo)}</b> · metric views: <b>{len(MVS)}</b> · certificados: <b>{len(CERTIFICAR) + 1}</b></li>
<li>Subdomínios: <b>{len(SUBDOMINIOS)}</b> · Pages (publicadas + rascunhos): <b>{n_pages}</b></li>
<li><a href="{HOST}/discover/ontology?o={WS_ID}" target="_blank">Abrir Discover → Ontology</a> (procure o domínio <b>{DOM}</b>)</li>
{f'<li><a href="{APP_URL}" target="_blank">Abrir o app</a></li>' if APP_URL else ""}
<li>MCP gerenciado (Genie One): <code>{MCP_URL}</code></li>\n{f'<li>MCP Detetive de Carros: <code>{MCP_APP_URL}/mcp</code></li>' if MCP_APP_URL else ""}
<li><a href="{HOST}/genie/rooms/{GENIE_ID}?o={WS_ID}" target="_blank">Abrir o agente Genie</a></li>
<li><a href="{HOST}/explore/data/{CAT}/{SCH}?o={WS_ID}" target="_blank">Abrir o schema no Catalog</a></li>
</ul>
<p>Roteiro: Domínio → Subdomínios → Pages (glossário) → Metric views → Certified → <b>Review queue</b> (publicar um rascunho) → Agents (perguntar ao Genie) → App → MCP.</p>
""")
