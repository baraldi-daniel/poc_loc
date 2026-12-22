-- =====================================================================================
-- KAFKA · telemetria dos carros conectados (entra no pipeline na parte do Kafka)
-- bronze_telemetria (04_kafka_bronze.py) → silver_telemetria → gold_telemetria_hora
-- =====================================================================================

-- Telemetria: JSON do Kafka → colunas
CREATE OR REFRESH STREAMING TABLE silver_telemetria (
  CONSTRAINT placa_presente      EXPECT (placa IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT velocidade_plausivel EXPECT (velocidade_kmh BETWEEN 0 AND 220),
  CONSTRAINT combustivel_pct      EXPECT (combustivel_pct BETWEEN 0 AND 100)
)
COMMENT "Telemetria dos carros conectados (posição, velocidade, odômetro, eventos). Dados fictícios."
TBLPROPERTIES ("quality" = "silver")
AS SELECT t.*, topic, `partition`, `offset`, kafka_timestamp, ingerido_em
FROM (
  SELECT from_json(valor, 'placa STRING, ts TIMESTAMP, lat DOUBLE, lon DOUBLE, velocidade_kmh DOUBLE, odometro_km BIGINT, combustivel_pct INT, motor_ligado BOOLEAN, evento STRING') AS t,
         topic, `partition`, `offset`, kafka_timestamp, ingerido_em
  FROM STREAM(bronze_telemetria)
);

CREATE OR REFRESH MATERIALIZED VIEW gold_telemetria_hora
COMMENT "Eventos de direção por hora e cidade aproximada (excesso de velocidade, freada brusca). Dados fictícios."
AS SELECT date_trunc('HOUR', ts) AS hora, evento, count(*) AS eventos, count(DISTINCT placa) AS carros,
          round(avg(velocidade_kmh), 1) AS velocidade_media
FROM silver_telemetria
GROUP BY ALL;
