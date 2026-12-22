# Databricks notebook source
# MAGIC %md
# MAGIC ## Tarefa 3 · Qualidade com DQX
# MAGIC Aplica as regras de negócio em `silver_reservas`: o que passa vai para `reservas_validadas` (usada pelo dbt),
# MAGIC o resto para `reservas_quarentena` com o motivo. O percentual em quarentena sai como *task value* para a próxima etapa decidir.

# COMMAND ----------

# MAGIC %pip install -q "databricks-labs-dqx>=0.17"
# MAGIC %restart_python

# COMMAND ----------

# MAGIC %run ./_comum

# COMMAND ----------

resumo, por_regra = le.validar_reservas(spark, w, FQ)
print(resumo)
display(por_regra)
spark.sql(f"""CREATE TABLE IF NOT EXISTS {FQ}.historico_qualidade (executado_em TIMESTAMP, total BIGINT, quarentena BIGINT, pct_quarentena DOUBLE, origem STRING)
              COMMENT 'Histórico das validações do DQX (uma linha por execução).'""")
spark.sql(f"INSERT INTO {FQ}.historico_qualidade VALUES (current_timestamp(), {resumo['total']}, {resumo['quarentena_erro']}, {resumo['pct_quarentena']}, 'job')")
dbutils.jobs.taskValues.set("pct_quarentena", resumo["pct_quarentena"])
