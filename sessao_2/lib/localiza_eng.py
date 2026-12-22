"""Localiza · Sessão 2 (engenharia de dados): funções usadas pelo notebook principal e pelas tarefas do Job.

- gerar_lote(...)       → escreve um lote de arquivos fictícios na landing (JSON, CSV, CDC) e publica telemetria no "Kafka"
- validar_reservas(...) → regras de qualidade com DQX (válidas x quarentena)
Os dados são 100% fictícios.
"""
import datetime as dt
import json
import os
import re

import numpy as np
import pandas as pd

# Mesmos canais, segmentos e grupos de carro da Sessão 1 (localiza.locacao)
CANAIS = ["App", "Site", "Agência", "Agência de viagem", "Corporativo"]
PESO_CANAL = [0.38, 0.28, 0.16, 0.08, 0.10]
SEGMENTOS = ["Lazer", "Motorista de aplicativo", "Viagem a trabalho", "Corporativo", "Gestão de Frotas"]
PESO_SEG = [0.55, 0.15, 0.15, 0.10, 0.05]
GRUPOS = [("A", "Grupo A · Econômico", "Econômico", 119.0), ("B", "Grupo B · Compacto", "Compacto", 139.0),
          ("C", "Grupo C · Compacto automático", "Compacto", 159.0), ("F", "Grupo F · Sedã", "Sedã", 189.0),
          ("G", "Grupo G · SUV compacto", "SUV", 219.0), ("H", "Grupo H · SUV médio", "SUV", 289.0),
          ("K", "Grupo K · Executivo", "Executivo", 399.0), ("P", "Grupo P · Picape", "Picape", 259.0),
          ("U", "Grupo U · Utilitário", "Utilitário", 299.0), ("X", "Grupo X · Elétrico", "Elétrico", 329.0)]
PESO_GRUPO = {"A": 10, "B": 22, "C": 16, "F": 10, "G": 16, "H": 8, "K": 4, "P": 8, "U": 3, "X": 3}
CIDADES = [("São Paulo", "SP", "Sudeste", -23.55, -46.63), ("Campinas", "SP", "Sudeste", -22.91, -47.06), ("Guarulhos", "SP", "Sudeste", -23.46, -46.53),
           ("Rio de Janeiro", "RJ", "Sudeste", -22.91, -43.17), ("Belo Horizonte", "MG", "Sudeste", -19.92, -43.94), ("Confins", "MG", "Sudeste", -19.63, -43.97),
           ("Curitiba", "PR", "Sul", -25.43, -49.27), ("Porto Alegre", "RS", "Sul", -30.03, -51.23), ("Florianópolis", "SC", "Sul", -27.59, -48.55),
           ("Salvador", "BA", "Nordeste", -12.97, -38.50), ("Recife", "PE", "Nordeste", -8.05, -34.88), ("Fortaleza", "CE", "Nordeste", -3.73, -38.52),
           ("Brasília", "DF", "Centro-Oeste", -15.79, -47.88), ("Goiânia", "GO", "Centro-Oeste", -16.68, -49.25), ("Manaus", "AM", "Norte", -3.12, -60.02),
           ("Belém", "PA", "Norte", -1.46, -48.49)]
COORD = {c[0]: (c[3], c[4]) for c in CIDADES} | {
    "Ribeirão Preto": (-21.18, -47.81), "Niterói": (-22.88, -43.10), "Uberlândia": (-18.92, -48.28), "Vitória": (-20.32, -40.34),
    "Londrina": (-23.31, -51.16), "Joinville": (-26.30, -48.85), "Cuiabá": (-15.60, -56.10), "Campo Grande": (-20.47, -54.62),
    "Natal": (-5.79, -35.21), "Maceió": (-9.67, -35.74), "São Luís": (-2.53, -44.30), "Porto Velho": (-8.76, -63.90)}
CLIENTES_LOTE1, NOVOS_POR_LOTE = 3000, 120
N_PLACAS = 600


_CAD: dict = {}  # cadastros da Sessão 1, quando carregados


def carregar_cadastros(spark, origem):
    """Usa agências, grupos de carro, clientes e frota da Sessão 1 (ex.: 'localiza.locacao'). Sem a origem, gera cadastros próprios."""
    _CAD.clear()
    if not origem:
        return False
    try:
        ag = spark.table(f"{origem}.agencias").select("agencia_id", "nome", "cidade", "uf", "regiao", "tipo").toPandas()
        gr = spark.table(f"{origem}.grupos_carro").select("grupo_id", "nome", "categoria", "diaria_base").toPandas()
        # segmento sai do tipo de pessoa (PF/PJ): colunas da Sessão 1 podem ter máscara (LGPD/ABAC) para quem roda
        cl = spark.table(f"{origem}.clientes").select("cliente_id", "uf", "tipo_pessoa").toPandas()
        ve = (spark.table(f"{origem}.veiculos").where("negocio = 'Aluguel de Carros' AND status <> 'Vendido'")
              .select("placa", "grupo_id", "agencia_id").toPandas())
    except Exception as e:  # noqa: BLE001
        print(f"cadastros da Sessão 1 indisponíveis em {origem} ({str(e)[:120]}): gerando cadastros próprios")
        return False
    r = np.random.default_rng(11)
    pf = r.choice(["Lazer", "Motorista de aplicativo", "Viagem a trabalho"], len(cl), p=[0.62, 0.18, 0.20])
    pj = r.choice(["Corporativo", "Gestão de Frotas"], len(cl), p=[0.65, 0.35])
    cl["segmento"] = np.where(cl.tipo_pessoa == "PJ", pj, pf)
    cl = cl.drop(columns="tipo_pessoa")
    ag["latitude"] = [COORD.get(c, (-15.8, -47.9))[0] for c in ag.cidade]
    ag["longitude"] = [COORD.get(c, (-15.8, -47.9))[1] for c in ag.cidade]
    _CAD.update(agencias=ag.sort_values("agencia_id").reset_index(drop=True),
                grupos=[tuple(x) for x in gr.sort_values("grupo_id").itertuples(index=False)],
                clientes=cl.sort_values("cliente_id").reset_index(drop=True), veiculos=ve.sort_values("placa").reset_index(drop=True))
    print(f"cadastros da Sessão 1 ({origem}): {len(ag)} agências, {len(gr)} grupos, {len(cl)} clientes, {len(ve)} carros de aluguel")
    return True


def agencias():
    if "agencias" in _CAD:
        return _CAD["agencias"].copy()
    linhas = []
    for cid, uf, reg, lat, lon in CIDADES:
        for tipo in ["Aeroporto", "Bairro", "Shopping"][: 3 if uf in ("SP", "RJ", "MG") else 2]:
            linhas.append(dict(agencia_id=f"AG{len(linhas) + 1:04d}", nome=f"{cid} · {tipo}", cidade=cid, uf=uf, regiao=reg, tipo=tipo, latitude=lat, longitude=lon))
    return pd.DataFrame(linhas)


def grupos():
    return _CAD.get("grupos") or GRUPOS


def clientes_base():
    """Clientes que já existem antes do lote 1 (cliente_id, uf, segmento)."""
    if "clientes" in _CAD:
        return _CAD["clientes"]
    r = np.random.default_rng(3)
    ufs = agencias().uf.unique()
    return pd.DataFrame(dict(cliente_id=[f"C{i:07d}" for i in range(1, CLIENTES_LOTE1 + 1)], uf=r.choice(ufs, CLIENTES_LOTE1),
                             segmento=r.choice(SEGMENTOS, CLIENTES_LOTE1, p=PESO_SEG)))


def placas():
    """Carros com telemetria: os primeiros da frota de aluguel da Sessão 1 (ou placas geradas)."""
    if "veiculos" in _CAD:
        return _CAD["veiculos"].placa.head(N_PLACAS).tolist()
    r = np.random.default_rng(7)
    letras = np.array(list("ABCDEFGHIJKLMNOPQRSTUVWXYZ"))
    return [f"{''.join(r.choice(letras, 3))}{r.integers(0, 10)}{r.choice(letras)}{r.integers(10, 100)}" for _ in range(N_PLACAS)]


def escrever_referencias(landing):
    """Cadastros que mudam pouco: agências e grupos de carro (CSV)."""
    os.makedirs(f"{landing}/referencia", exist_ok=True)
    agencias().to_csv(f"{landing}/referencia/agencias.csv", index=False)
    pd.DataFrame(grupos(), columns=["grupo_id", "nome", "categoria", "diaria_tabela"]).to_csv(f"{landing}/referencia/grupos.csv", index=False)


def proximo_lote(landing):
    os.makedirs(f"{landing}/reservas", exist_ok=True)
    ns = [int(m.group(1)) for f in os.listdir(f"{landing}/reservas") if (m := re.match(r"lote_(\d+)", f))]
    return max(ns, default=0) + 1


def _placas_do_grupo(grupos_ids, pl, r):
    """Devolução: um carro do mesmo grupo reservado (frota da Sessão 1) ou qualquer placa."""
    if "veiculos" not in _CAD:
        return r.choice(pl, len(grupos_ids)) if len(grupos_ids) else []
    por_grupo = _CAD["veiculos"].groupby("grupo_id").placa.apply(list).to_dict()
    return [por_grupo[gid][int(r.integers(0, len(por_grupo[gid])))] if gid in por_grupo else pl[int(r.integers(0, len(pl)))] for gid in grupos_ids]


def _jsonl(df, caminho):
    os.makedirs(os.path.dirname(caminho), exist_ok=True)
    df.to_json(caminho, orient="records", lines=True, force_ascii=False)


def gerar_lote(spark, landing, kafka, lote=None, taxa_erros=0.03, agora=None):
    """Escreve um lote de arquivos na landing e publica a telemetria no tópico.

    kafka = {"modo": "simulado"|"kafka", "topico": ..., "tabela_simulada": "cat.sch.tabela", "opcoes": {...opções spark kafka...}}
    Lote 1 = carga histórica (12 meses). Lotes seguintes = poucos dias, com uma coluna nova (cupom_desconto) para mostrar evolução de schema.
    """
    lote = lote or proximo_lote(landing)
    agora = agora or dt.datetime.now().replace(microsecond=0)
    r = np.random.default_rng(1000 + lote)
    escrever_referencias(landing)
    ags = agencias()
    pl = placas()

    # ---------------------------------------------------------------- clientes (CDC do CRM)
    base = clientes_base()
    pref, larg = ("CL", 6) if "clientes" in _CAD else ("C", 7)
    ultimo = int(base.cliente_id.str[len(pref):].astype(int).max())
    novo_id = lambda i: f"{pref}{i:0{larg}d}"  # noqa: E731
    ate = ultimo + NOVOS_POR_LOTE * max(0, lote - 2)  # clientes criados pelos lotes anteriores
    existentes = base.cliente_id.tolist() + [novo_id(i) for i in range(ultimo + 1, ate + 1)]
    if lote == 1:  # carga inicial: o cadastro atual inteiro
        ids_novos, upd, dele = base.cliente_id.tolist(), [], []
    else:
        ids_novos = [novo_id(i) for i in range(ate + 1, ate + NOVOS_POR_LOTE + 1)]
        upd = list(r.choice(existentes, 200, replace=False))
        dele = [x for x in r.choice(existentes, 12, replace=False) if x not in upd]
    seg_base, uf_base = dict(zip(base.cliente_id, base.segmento)), dict(zip(base.cliente_id, base.uf))
    cidade_uf = ags.groupby("uf").cidade.first().to_dict()
    eventos = []
    seq = lote * 1_000_000
    for op, ids in (("INSERT", ids_novos), ("UPDATE", upd), ("DELETE", dele)):
        for cid in ids:
            seq += 1
            if lote == 1:
                uf, seg = uf_base[cid], seg_base[cid]
            else:  # mudança de endereço ou de segmento
                a = ags.iloc[int(r.integers(0, len(ags)))]
                uf, seg = a.uf, SEGMENTOS[int(r.choice(len(SEGMENTOS), p=PESO_SEG))]
            eventos.append(dict(operacao=op, cliente_id=cid, nome=f"Cliente {cid}", cidade=cidade_uf.get(uf, ags.cidade.iloc[0]), uf=uf,
                                segmento=seg, email=f"{cid.lower()}@exemplo.com.br",
                                data_evento=(agora - dt.timedelta(minutes=int(r.integers(1, 600)))).isoformat(), sequencia=seq))
    _jsonl(pd.DataFrame(eventos), f"{landing}/clientes_cdc/lote_{lote:03d}.json")
    ids_validos = existentes + (ids_novos if lote > 1 else [])

    # ---------------------------------------------------------------- reservas (site, app, agências) em JSON
    n = 20000 if lote == 1 else 3000
    janela_dias = 365 if lote == 1 else 3
    G = grupos()
    peso = np.array([PESO_GRUPO.get(x[0], 5) for x in G], float)
    g = r.choice(len(G), n, p=peso / peso.sum())
    ag_ret = r.integers(0, len(ags), n)
    ag_dev = np.where(r.random(n) < 0.85, ag_ret, r.integers(0, len(ags), n))
    data_res = pd.to_datetime([agora - dt.timedelta(minutes=int(x)) for x in r.integers(5, janela_dias * 24 * 60, n)])
    retirada = data_res + pd.to_timedelta(r.integers(2, 20 * 24, n), unit="h")
    diarias = np.clip(r.gamma(2.0, 2.5, n).round().astype(int), 1, 45)
    devolucao = retirada + pd.to_timedelta(diarias, unit="D")
    canal = r.choice(CANAIS, n, p=PESO_CANAL)
    diaria_tab = np.array([G[i][3] for i in g])
    fator = np.where(diarias >= 15, 0.78, 1.0) * np.where(canal == "Corporativo", 0.84, 1.0) * r.normal(1.0, 0.06, n)
    status = np.where(retirada > agora, "Confirmada", r.choice(["Concluída", "Cancelada", "No-show"], n, p=[0.85, 0.08, 0.07]))
    res = pd.DataFrame(dict(
        reserva_id=[f"R{lote:03d}{i:07d}" for i in range(1, n + 1)], cliente_id=r.choice(ids_validos, n),
        agencia_retirada=ags.agencia_id.values[ag_ret], agencia_devolucao=ags.agencia_id.values[ag_dev], grupo_id=[G[i][0] for i in g],
        canal=canal, status=status, data_reserva=data_res.strftime("%Y-%m-%dT%H:%M:%S"), data_retirada=retirada.strftime("%Y-%m-%dT%H:%M:%S"),
        data_devolucao_prevista=devolucao.strftime("%Y-%m-%dT%H:%M:%S"), diarias=diarias, valor_diaria=(diaria_tab * fator).round(2)))
    if lote > 1:  # coluna nova a partir do lote 2 → evolução de schema no Auto Loader
        res["cupom_desconto"] = np.where(r.random(n) < 0.18, r.choice(["BEMVINDO10", "FDS15", "CORP5", "APP20"], n), None)
    # registros com problema (para as expectations e o DQX encontrarem)
    k = max(1, int(n * taxa_erros / 4))
    idx = r.choice(n, 4 * k, replace=False)
    res.loc[idx[:k], "cliente_id"] = None
    res.loc[idx[k:2 * k], "valor_diaria"] = -res.loc[idx[k:2 * k], "valor_diaria"]
    res.loc[idx[2 * k:3 * k], "data_devolucao_prevista"] = (retirada[idx[2 * k:3 * k]] - pd.Timedelta(days=2)).strftime("%Y-%m-%dT%H:%M:%S")
    res.loc[idx[3 * k:], "canal"] = "desconhecido"
    dup = res.sample(max(1, n // 400), random_state=lote)  # reenvio duplicado de alguns registros
    res = pd.concat([res, dup], ignore_index=True)
    partes = 4 if lote == 1 else 2
    tam = -(-len(res) // partes)
    for p in range(partes):
        _jsonl(res.iloc[p * tam:(p + 1) * tam], f"{landing}/reservas/lote_{lote:03d}/reservas_{p + 1}.json")

    # ---------------------------------------------------------------- devoluções (check-in nas agências) em CSV
    conc = res[(res.status == "Concluída") & (pd.to_datetime(res.data_devolucao_prevista) <= agora)].drop_duplicates("reserva_id")
    m = len(conc)
    dev = pd.DataFrame(dict(
        contrato_id=[f"K{lote:03d}{i:07d}" for i in range(1, m + 1)], reserva_id=conc.reserva_id.values, placa=_placas_do_grupo(conc.grupo_id.values, pl, r),
        agencia_devolucao=conc.agencia_devolucao.values,
        data_devolucao=(pd.to_datetime(conc.data_devolucao_prevista.values) + pd.to_timedelta(r.normal(0, 5, m).round(), unit="h")).strftime("%Y-%m-%d %H:%M:%S"),
        km_rodados=np.clip(r.gamma(2.2, 0.9, m) * conc.diarias.values * 45, 5, 20000).round(0).astype(int),
        nivel_combustivel=r.integers(0, 9, m), avarias=np.where(r.random(m) < 0.06, "sim", "não")))
    dev["valor_total"] = (conc.valor_diaria.values * conc.diarias.values * np.where(dev.avarias == "sim", 1.12, 1.0) + np.where(dev.nivel_combustivel < 4, 85.0, 0)).round(2)
    bad = r.choice(m, max(1, m // 300), replace=False) if m else []
    dev.loc[bad, "km_rodados"] = -1
    os.makedirs(f"{landing}/devolucoes", exist_ok=True)
    dev.to_csv(f"{landing}/devolucoes/lote_{lote:03d}.csv", index=False)

    if kafka:  # telemetria no Kafka só quando pedida (a Sessão 2 mostra o Kafka no fim)
        publicar_telemetria(spark, kafka, lote, agora)

    return dict(lote=lote, reservas=len(res), devolucoes=m, eventos_cdc=len(eventos), coluna_nova=lote > 1)


def publicar_telemetria(spark, kafka, lote=1, agora=None, n=None):
    """Telemetria dos carros conectados (posição, velocidade, odômetro, combustível, eventos) publicada no tópico Kafka (real ou simulado)."""
    agora = agora or dt.datetime.now().replace(microsecond=0)
    r = np.random.default_rng(9000 + lote)
    pl = placas()
    nt = n or (8000 if lote == 1 else 4000)
    pi = r.integers(0, len(pl), nt)
    base = [CIDADES[i % len(CIDADES)] for i in pi]
    ts = [agora - dt.timedelta(seconds=int(x)) for x in r.integers(0, 3 * 3600, nt)]
    vel = np.clip(r.normal(62, 28, nt), 0, 185).round(1)
    ev = np.where(vel > 120, "excesso_velocidade", r.choice(["normal", "freada_brusca", "bateria_baixa", "porta_aberta"], nt, p=[0.93, 0.04, 0.02, 0.01]))
    valores = [json.dumps(dict(placa=pl[pi[i]], ts=ts[i].isoformat(), lat=round(base[i][3] + r.normal(0, 0.08), 5), lon=round(base[i][4] + r.normal(0, 0.08), 5),
                               velocidade_kmh=float(vel[i]), odometro_km=int(15000 + pi[i] * 97 + r.integers(0, 50)), combustivel_pct=int(r.integers(3, 101)),
                               motor_ligado=bool(vel[i] > 0 or r.random() < 0.3), evento=str(ev[i])), ensure_ascii=False) for i in range(nt)]
    tel = pd.DataFrame(dict(key=[pl[i] for i in pi], value=valores))
    publicar_kafka(spark, tel, kafka)

    return nt


def publicar_kafka(spark, pdf, kafka):
    """modo kafka → escreve no tópico real; modo simulado → grava na tabela com o mesmo formato de um registro Kafka."""
    from pyspark.sql import functions as F
    df = spark.createDataFrame(pdf)
    if kafka["modo"] == "kafka":
        df.select("key", "value").write.format("kafka").options(**kafka["opcoes"]).option("topic", kafka["topico"]).save()
        return
    tab = kafka["tabela_simulada"]
    spark.sql(f"CREATE TABLE IF NOT EXISTS {tab} (key STRING, value STRING, topic STRING, `partition` INT, `offset` BIGINT, `timestamp` TIMESTAMP) "
              "COMMENT 'Tópico Kafka simulado (mesmo formato de um registro Kafka: key, value, topic, partition, offset, timestamp). Dados fictícios.'")
    ini = spark.sql(f"SELECT coalesce(max(`offset`), -1) + 1 FROM {tab}").collect()[0][0]
    (df.withColumn("topic", F.lit(kafka["topico"])).withColumn("partition", (F.abs(F.hash("key")) % 6).cast("int"))
       .withColumn("offset", (F.monotonically_increasing_id() + F.lit(ini)).cast("bigint")).withColumn("timestamp", F.current_timestamp())
       .write.mode("append").saveAsTable(tab))


def opcoes_kafka(bootstrap, usuario=None, senha=None, mecanismo="PLAIN"):
    o = {"kafka.bootstrap.servers": bootstrap}
    if usuario:
        o.update({"kafka.security.protocol": "SASL_SSL", "kafka.sasl.mechanism": mecanismo,
                  "kafka.sasl.jaas.config": f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="{usuario}" password="{senha}";'})
    return o


# ==================================================================== DQX
# Obs.: no DQX, texto em "allowed" é expressão de coluna; valores literais vão entre aspas simples.
CHECAGENS_RESERVAS = [
    {"name": "cliente_obrigatorio", "criticality": "error", "check": {"function": "is_not_null", "arguments": {"column": "cliente_id"}}},
    {"name": "diaria_valida", "criticality": "error", "check": {"function": "is_in_range", "arguments": {"column": "valor_diaria", "min_limit": 50, "max_limit": 3000}}},
    {"name": "canal_conhecido", "criticality": "error", "check": {"function": "is_in_list", "arguments": {"column": "canal", "allowed": [f"'{c}'" for c in CANAIS]}}},
    {"name": "periodo_coerente", "criticality": "error",
     "check": {"function": "sql_expression", "arguments": {"expression": "data_devolucao_prevista >= data_retirada", "msg": "devolução prevista antes da retirada"}}},
    {"name": "grupo_conhecido", "criticality": "warn", "check": {"function": "is_in_list", "arguments": {"column": "grupo_id", "allowed": [f"'{x[0]}'" for x in GRUPOS]}}},
    {"name": "reserva_sem_duplicidade", "criticality": "warn", "check": {"function": "is_unique", "arguments": {"columns": ["reserva_id"]}}},
    {"name": "reserva_nao_futura", "criticality": "warn", "check": {"function": "is_not_in_future", "arguments": {"column": "data_reserva", "offset": 3600}}},
]


def validar_reservas(spark, ws, fq):
    """Aplica as regras do DQX em silver_reservas: válidas → reservas_validadas; com erro ou alerta → reservas_quarentena."""
    from databricks.labs.dqx.engine import DQEngine
    from pyspark.sql import functions as F
    dq = DQEngine(ws, spark)
    df = spark.read.table(f"{fq}.silver_reservas")
    for c in CHECAGENS_RESERVAS:  # grupos de carro de acordo com o cadastro em uso (Sessão 1 ou próprio)
        if c["name"] == "grupo_conhecido":
            c["check"]["arguments"]["allowed"] = [f"'{x[0]}'" for x in grupos()]
    erros = dq.validate_checks(CHECAGENS_RESERVAS)
    if erros.has_errors:
        raise ValueError(f"checagens inválidas: {erros}")
    validas, quarentena = dq.apply_checks_by_metadata_and_split(df, CHECAGENS_RESERVAS)
    (validas.withColumn("validado_em", F.current_timestamp()).write.mode("overwrite").option("overwriteSchema", "true")
        .option("delta.enableChangeDataFeed", "true").saveAsTable(f"{fq}.reservas_validadas"))
    quarentena.withColumn("validado_em", F.current_timestamp()).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{fq}.reservas_quarentena")
    q = spark.read.table(f"{fq}.reservas_quarentena")
    total = df.count()
    com_erro = q.where(F.size("_errors") > 0).count()
    resumo = (q.select(F.explode(F.concat(F.coalesce("_errors", F.array()), F.coalesce("_warnings", F.array()))).alias("r"))
                .groupBy(F.col("r.name").alias("regra"), F.when(F.col("r.name").isin([c["name"] for c in CHECAGENS_RESERVAS if c["criticality"] == "error"]), "erro").otherwise("alerta").alias("criticidade"))
                .count().orderBy(F.desc("count")).toPandas())
    return dict(total=total, quarentena_erro=com_erro, validas=spark.read.table(f"{fq}.reservas_validadas").count(),
                pct_quarentena=round(100.0 * com_erro / max(total, 1), 2)), resumo


# ==================================================================== Lakebase (Postgres): destino do Spark Real-Time Mode
def conectar_lakebase(w, projeto, usuario):
    """Conexão psycopg no endpoint primário do branch production (token OAuth de 1 h gerado pelo SDK)."""
    import psycopg
    ep = f"projects/{projeto}/branches/production/endpoints/primary"
    host = w.api_client.do("GET", f"/api/2.0/postgres/{ep}")["status"]["hosts"]["host"]
    tok = w.postgres.generate_database_credential(endpoint=ep).token
    return psycopg.connect(host=host, dbname="databricks_postgres", user=usuario, password=tok, sslmode="require", autocommit=True)


