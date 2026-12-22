# Databricks notebook source
# MAGIC %md
# MAGIC ## Spark Structured Streaming · Real-Time Mode (RTM)
# MAGIC **Alerta de excesso de velocidade em milissegundos**: telemetria do Kafka → filtro + enriquecimento (broadcast join com a frota da Sessão 1)
# MAGIC → gravação direta no Postgres do **Lakebase** (conector nativo `postgresql`), pronto para um app ou central de monitoramento consultar.
# MAGIC
# MAGIC - Origem: o tópico Kafka real (`kafka_modo = kafka`) ou, sem broker, a fonte `rate` gerando eventos de telemetria.
# MAGIC - RTM processa registro a registro (não em micro-lotes): latência de ponta a ponta em milissegundos.
# MAGIC - Requisitos: cluster **clássico dedicado**, DBR 18.3+, sem Photon/autoscaling/spot e `spark.databricks.streaming.realTimeMode.enabled = true`
# MAGIC   (o notebook principal cria esse cluster só pelo tempo da demonstração).

# COMMAND ----------

# MAGIC %run ./_comum

# COMMAND ----------

dbutils.widgets.text("rtm_minutos", "3")
dbutils.widgets.text("eventos_por_segundo", "50")
MINUTOS = float(dbutils.widgets.get("rtm_minutos") or 3)
EPS = int(dbutils.widgets.get("eventos_por_segundo") or 50)
assert P["lakebase"], "Informe o projeto Lakebase (parâmetro lakebase)."

from pyspark.sql import functions as F

PLACAS = le.placas()
if P["kafka_modo"] == "kafka":
    u = dbutils.secrets.get(P["kafka_secret_scope"], "kafka_usuario") if P["kafka_secret_scope"] else None
    s = dbutils.secrets.get(P["kafka_secret_scope"], "kafka_senha") if P["kafka_secret_scope"] else None
    ESQ = "placa STRING, ts TIMESTAMP, lat DOUBLE, lon DOUBLE, velocidade_kmh DOUBLE, odometro_km BIGINT, combustivel_pct INT, motor_ligado BOOLEAN, evento STRING"
    eventos = (spark.readStream.format("kafka").options(**le.opcoes_kafka(P["kafka_bootstrap"], u, s)).option("subscribe", P["kafka_topico"])
               .option("startingOffsets", "latest").option("maxPartitions", 2).load()
               .select(F.from_json(F.col("value").cast("string"), ESQ).alias("t"), F.col("timestamp").alias("gerado_em"), "offset")
               .select("t.placa", "t.velocidade_kmh", "t.lat", "t.lon", "gerado_em", F.concat_ws("-", "t.placa", "offset").alias("alerta_id")))
else:  # sem broker: a fonte rate gera um evento por placa em sequência, com velocidade aleatória
    pl = F.array(*[F.lit(x) for x in PLACAS])
    eventos = (spark.readStream.format("rate").option("rowsPerSecond", EPS).option("numPartitions", 2).load()
               .select(F.col("timestamp").alias("gerado_em"), "value")
               .withColumn("placa", F.element_at(pl, (F.col("value") % len(PLACAS)).cast("int") + 1))
               .withColumn("velocidade_kmh", F.round(F.lit(55) + F.rand() * 100, 1))
               .withColumn("lat", F.round(F.lit(-23.55) + F.rand() * 0.2 - 0.1, 5)).withColumn("lon", F.round(F.lit(-46.63) + F.rand() * 0.2 - 0.1, 5))
               .withColumn("alerta_id", F.concat(F.lit("RT"), F.col("value").cast("string"))))

# enriquecimento: modelo e grupo de cada carro (frota da Sessão 1), pequeno o bastante para broadcast — o único join stream-static aceito em RTM
frota = F.broadcast(spark.read.table(f"{P['origem_cadastros']}.veiculos").select("placa", "modelo", "grupo_id")) if P["origem_cadastros"] else None
alertas = eventos.where("velocidade_kmh > 130")
if frota is not None:
    alertas = alertas.join(frota, "placa", "left")
else:
    alertas = alertas.withColumn("modelo", F.lit(None).cast("string")).withColumn("grupo_id", F.lit(None).cast("string"))
alertas = alertas.select("alerta_id", "placa", "modelo", "grupo_id", "velocidade_kmh", "lat", "lon", "gerado_em",
                         F.when(F.col("velocidade_kmh") >= 150, "crítico").otherwise("alto").alias("nivel"))

consulta = (alertas.writeStream.format("postgresql").outputMode("update")
            .option("endpoint", f"{P['lakebase']}.production").option("dbtable", "tempo_real.alertas_excesso_velocidade")
            .option("batchinterval", "100 milliseconds")
            .option("checkpointLocation", f"{LANDING}/_checkpoints/rtm_{int(__import__('time').time())}")
            .trigger(realTime="1 minute")  # duração do lote longo (checkpoint); em produção use 5 minutos ou mais
            .start())
print(f"RTM rodando por {MINUTOS} min ({'Kafka' if P['kafka_modo'] == 'kafka' else f'{EPS} eventos/s da fonte rate'}) → Lakebase tempo_real.alertas_excesso_velocidade")
consulta.awaitTermination(int(MINUTOS * 60))
progresso = consulta.lastProgress
consulta.stop()
print("parado. último progresso:", {k: progresso.get(k) for k in ("numInputRows", "inputRowsPerSecond", "processedRowsPerSecond")} if progresso else None)
