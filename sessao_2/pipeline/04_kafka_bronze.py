# =====================================================================================
# BRONZE · telemetria dos carros conectados vinda do Kafka
#   kafka_modo = kafka    → lê o tópico real (spark.readStream.format("kafka"))
#   kafka_modo = simulado → lê uma tabela com o MESMO formato de um registro Kafka
# O resto do pipeline é igual nos dois modos.
# =====================================================================================
from pyspark import pipelines as dp
from pyspark.sql import functions as F

MODO = spark.conf.get("kafka_modo", "simulado")


def _fonte():
    if MODO == "kafka":
        opcoes = {"kafka.bootstrap.servers": spark.conf.get("kafka_bootstrap"), "subscribe": spark.conf.get("kafka_topico"),
                  "startingOffsets": "earliest", "failOnDataLoss": "false"}
        escopo = spark.conf.get("kafka_secret_scope", "")
        if escopo:
            usuario, senha = dbutils.secrets.get(escopo, "kafka_usuario"), dbutils.secrets.get(escopo, "kafka_senha")  # noqa: F821
            opcoes.update({"kafka.security.protocol": "SASL_SSL", "kafka.sasl.mechanism": "PLAIN",
                           "kafka.sasl.jaas.config": f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username="{usuario}" password="{senha}";'})
        return spark.readStream.format("kafka").options(**opcoes).load()
    return spark.readStream.table(spark.conf.get("kafka_tabela_simulada"))


@dp.table(name="bronze_telemetria", comment="Telemetria dos carros conectados (registro Kafka bruto: key, value, partição, offset). Dados fictícios.",
          table_properties={"quality": "bronze"})
def bronze_telemetria():
    return _fonte().select(F.col("key").cast("string").alias("chave"), F.col("value").cast("string").alias("valor"), "topic", "partition", "offset",
                           F.col("timestamp").alias("kafka_timestamp"), F.current_timestamp().alias("ingerido_em"))
