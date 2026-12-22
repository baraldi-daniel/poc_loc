# Databricks notebook source
# MAGIC %md
# MAGIC ## Tarefa · Ingestão com Auto Loader (notebook, sem pipeline declarativo)
# MAGIC O Auto Loader lê da **landing no S3** só os arquivos novos (o checkpoint lembra o que já foi lido) e grava nas tabelas `bronze_nb_*`.
# MAGIC
# MAGIC **Evolução de schema** (`addNewColumns`): quando chega um arquivo com coluna nova, o stream **para de propósito**, registra o schema novo
# MAGIC e, no reinício, a coluna entra na tabela. Por isso esta tarefa tem **retry** no Job — é o padrão recomendado para Auto Loader em notebooks.

# COMMAND ----------

# MAGIC %run ./_comum

# COMMAND ----------

from pyspark.sql import functions as F

CHK = f"/Volumes/{CAT}/{SCH}/checkpoints/job_notebooks"
FONTES = [("reservas", "json", "bronze_nb_reservas"), ("devolucoes", "csv", "bronze_nb_devolucoes"), ("clientes_cdc", "json", "bronze_nb_clientes_cdc")]
antes = {t: (spark.table(f"{CAT}.{SCH}.{t}").count() if spark.catalog.tableExists(f"{CAT}.{SCH}.{t}") else 0) for _, _, t in FONTES}
for pasta, formato, tabela in FONTES:
    leitor = (spark.readStream.format("cloudFiles").option("cloudFiles.format", formato)
              .option("cloudFiles.schemaLocation", f"{CHK}/{tabela}/schema")
              .option("cloudFiles.schemaEvolutionMode", "addNewColumns")     # coluna nova → para, registra e entra no reinício
              .option("cloudFiles.inferColumnTypes", "true"))
    if formato == "csv":
        leitor = leitor.option("header", "true")
    (leitor.load(f"{LANDING}/{pasta}")
        .withColumn("arquivo_origem", F.col("_metadata.file_path")).withColumn("ingerido_em", F.current_timestamp())
        .writeStream.option("checkpointLocation", f"{CHK}/{tabela}/checkpoint").option("mergeSchema", "true")
        .trigger(availableNow=True).toTable(f"{CAT}.{SCH}.{tabela}").awaitTermination())
novas = {t: spark.table(f"{CAT}.{SCH}.{t}").count() - antes[t] for _, _, t in FONTES}
print("linhas novas por tabela:", novas)
print("colunas de bronze_nb_devolucoes:", spark.table(f"{CAT}.{SCH}.bronze_nb_devolucoes").columns)
dbutils.jobs.taskValues.set("linhas_novas", sum(novas.values()))
