# Databricks notebook source
# MAGIC %md
# MAGIC ## Tarefa · Transformação com PySpark e CDC com MERGE (sem pipeline declarativo)
# MAGIC - `silver_nb_reservas`: tipagem, uma linha por reserva (a mais recente) e **MERGE** por `reserva_id` (rodar de novo não duplica).
# MAGIC - `clientes_merge`: o **CDC do CRM aplicado à mão** com `MERGE INTO` — evento mais recente por cliente, `DELETE`, `UPDATE` e `INSERT`.
# MAGIC
# MAGIC No pipeline declarativo (Parte 5) o mesmo resultado sai com `AUTO CDC`, de forma declarativa.

# COMMAND ----------

# MAGIC %run ./_comum

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

rs = (spark.table(f"{CAT}.{SCH}.bronze_nb_reservas")
      .where("reserva_id IS NOT NULL")
      .select("reserva_id", "cliente_id", "agencia_retirada", "agencia_devolucao", "grupo_id", "canal", "status",
              F.col("data_reserva").cast("timestamp").alias("data_reserva"), F.col("data_retirada").cast("timestamp").alias("data_retirada"),
              F.col("data_devolucao_prevista").cast("timestamp").alias("data_devolucao_prevista"),
              F.col("diarias").cast("int").alias("diarias"), F.col("valor_diaria").cast("double").alias("valor_diaria"), "ingerido_em")
      .withColumn("rn", F.row_number().over(Window.partitionBy("reserva_id").orderBy(F.desc("ingerido_em")))).where("rn = 1").drop("rn"))
rs.createOrReplaceTempView("novas_reservas")
spark.sql(f"CREATE TABLE IF NOT EXISTS {FQ}.silver_nb_reservas AS SELECT * FROM novas_reservas WHERE false")
r1 = spark.sql(f"""MERGE INTO {FQ}.silver_nb_reservas t USING novas_reservas s ON t.reserva_id = s.reserva_id
                   WHEN MATCHED AND s.ingerido_em > t.ingerido_em THEN UPDATE SET *
                   WHEN NOT MATCHED THEN INSERT *""").collect()[0].asDict()
print("silver_nb_reservas:", r1)

spark.sql(f"""CREATE TABLE IF NOT EXISTS {FQ}.clientes_merge (cliente_id STRING, nome STRING, cidade STRING, uf STRING, segmento STRING, email STRING,
              atualizado_em TIMESTAMP, sequencia BIGINT) COMMENT 'Clientes (foto atual) mantidos com MERGE INTO manual, para comparar com o AUTO CDC.'""")
r2 = spark.sql(f"""
MERGE INTO {FQ}.clientes_merge t
USING (
  SELECT * EXCEPT (rn) FROM (
    SELECT operacao, cliente_id, nome, cidade, uf, segmento, email, CAST(data_evento AS TIMESTAMP) AS atualizado_em, CAST(sequencia AS BIGINT) AS sequencia,
           row_number() OVER (PARTITION BY cliente_id ORDER BY CAST(sequencia AS BIGINT) DESC) AS rn   -- só o evento mais recente de cada cliente
    FROM {FQ}.bronze_nb_clientes_cdc)
  WHERE rn = 1) s
ON t.cliente_id = s.cliente_id
WHEN MATCHED AND s.sequencia > t.sequencia AND s.operacao = 'DELETE' THEN DELETE
WHEN MATCHED AND s.sequencia > t.sequencia THEN
  UPDATE SET nome = s.nome, cidade = s.cidade, uf = s.uf, segmento = s.segmento, email = s.email, atualizado_em = s.atualizado_em, sequencia = s.sequencia
WHEN NOT MATCHED AND s.operacao <> 'DELETE' THEN
  INSERT (cliente_id, nome, cidade, uf, segmento, email, atualizado_em, sequencia)
  VALUES (s.cliente_id, s.nome, s.cidade, s.uf, s.segmento, s.email, s.atualizado_em, s.sequencia)""").collect()[0].asDict()
print("clientes_merge:", r2)
dbutils.jobs.taskValues.set("reservas_silver", spark.table(f"{FQ}.silver_nb_reservas").count())
