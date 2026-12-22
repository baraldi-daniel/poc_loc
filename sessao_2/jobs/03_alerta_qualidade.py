# Databricks notebook source
# MAGIC %md
# MAGIC ## Tarefa · Alerta de qualidade
# MAGIC Só roda quando a quarentena passa do limite. Registra o alerta e **falha de propósito**: o Job dispara a notificação
# MAGIC de falha (e-mail) e o dbt não publica dados ruins.

# COMMAND ----------

# MAGIC %run ./_comum

# COMMAND ----------

pct = dbutils.jobs.taskValues.get("validar_dqx", "pct_quarentena", default=-1, debugValue=-1)
spark.sql(f"""CREATE TABLE IF NOT EXISTS {FQ}.alertas_qualidade (criado_em TIMESTAMP, pct_quarentena DOUBLE, limite DOUBLE, mensagem STRING)""")
msg = f"Quarentena de {pct}% acima do limite de {P['limite_quarentena_pct']}%: publicação do dbt suspensa."
spark.sql(f"INSERT INTO {FQ}.alertas_qualidade VALUES (current_timestamp(), {pct}, {P['limite_quarentena_pct']}, '{msg}')")
raise Exception(msg)
