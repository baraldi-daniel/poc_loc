# Databricks notebook source
# MAGIC %md
# MAGIC ## Tarefa · Chegada de um lote novo
# MAGIC Simula os sistemas de origem gravando na **landing no S3**: reservas (JSON), devoluções (CSV) e CDC de clientes (JSON).
# MAGIC Depois que a parte do Kafka roda, o lote também publica telemetria dos carros no tópico.

# COMMAND ----------

# MAGIC %run ./_comum

# COMMAND ----------

kafka = {"modo": P["kafka_modo"], "topico": P["kafka_topico"], "tabela_simulada": f"{FQ}.kafka_topico_telemetria"}
if P["kafka_modo"] == "kafka":
    u = dbutils.secrets.get(P["kafka_secret_scope"], "kafka_usuario") if P["kafka_secret_scope"] else None
    s = dbutils.secrets.get(P["kafka_secret_scope"], "kafka_senha") if P["kafka_secret_scope"] else None
    kafka["opcoes"] = le.opcoes_kafka(P["kafka_bootstrap"], u, s)
com_kafka = P["kafka_modo"] == "kafka" or spark.catalog.tableExists(f"{CAT}.{SCH}.kafka_topico_telemetria")
res = le.gerar_lote(spark, LANDING, kafka if com_kafka else None)
print(res, "· telemetria no Kafka:", com_kafka)
dbutils.jobs.taskValues.set("lote", res["lote"])
