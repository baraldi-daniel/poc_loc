# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC <img src="https://raw.githubusercontent.com/lcpassuncao/poc_loc/main/images/localiza_logo.png">

# COMMAND ----------

# MAGIC %md 
# MAGIC # Read data from Apache Kafka

# COMMAND ----------

df = (spark.readStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "<server:ip>")
  .option("subscribe", "<topic>")
  .option("startingOffsets", "latest")
  .load()
)

# COMMAND ----------

# MAGIC %md # Write to a Delta table

# COMMAND ----------

(df.writeStream
  .option("checkpointLocation", "<checkpoint_path>")
  .toTable("<table_name>")`
)

# COMMAND ----------

# MAGIC %md # Write to a Kafka Sink

# COMMAND ----------

(df.writeStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "<server:ip>")
  .option("topic", "<topic>")
  .option("checkpointLocation", "<checkpoint_path>")
  .start()
)
