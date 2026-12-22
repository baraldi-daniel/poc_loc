-- =====================================================================================
-- SILVER · tipagem, limpeza e regras de qualidade (expectations)
--   ON VIOLATION DROP ROW → descarta;  sem ação → mantém e só registra a métrica
-- As métricas de cada expectation ficam no event log do pipeline.
-- =====================================================================================

CREATE OR REFRESH STREAMING TABLE silver_reservas (
  CONSTRAINT reserva_identificada   EXPECT (reserva_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT cliente_informado      EXPECT (cliente_id IS NOT NULL),
  CONSTRAINT diaria_positiva        EXPECT (valor_diaria > 0),
  CONSTRAINT periodo_coerente       EXPECT (data_devolucao_prevista >= data_retirada),
  CONSTRAINT canal_valido           EXPECT (canal IN ('App', 'Site', 'Agência', 'Agência de viagem', 'Corporativo'))
)
COMMENT "Reservas tipadas, com regras de qualidade. Dados fictícios."
TBLPROPERTIES ("quality" = "silver")
AS SELECT
  * EXCEPT (data_reserva, data_retirada, data_devolucao_prevista, diarias, valor_diaria, _rescued_data, arquivo_origem, ingerido_em),
  CAST(data_reserva AS TIMESTAMP)            AS data_reserva,
  CAST(data_retirada AS TIMESTAMP)           AS data_retirada,
  CAST(data_devolucao_prevista AS TIMESTAMP) AS data_devolucao_prevista,
  CAST(diarias AS INT)                       AS diarias,
  CAST(valor_diaria AS DOUBLE)               AS valor_diaria,
  arquivo_origem, ingerido_em
FROM STREAM(bronze_reservas);

CREATE OR REFRESH STREAMING TABLE silver_devolucoes (
  CONSTRAINT km_valido          EXPECT (km_rodados >= 0) ON VIOLATION DROP ROW,
  CONSTRAINT combustivel_valido EXPECT (nivel_combustivel BETWEEN 0 AND 8)
)
COMMENT "Devoluções tipadas (km rodados, combustível em oitavos, avarias). Dados fictícios."
TBLPROPERTIES ("quality" = "silver")
AS SELECT contrato_id, reserva_id, placa, agencia_devolucao, CAST(data_devolucao AS TIMESTAMP) AS data_devolucao,
          CAST(km_rodados AS INT) AS km_rodados, CAST(nivel_combustivel AS INT) AS nivel_combustivel,
          avarias = 'sim' AS teve_avaria, CAST(valor_total AS DOUBLE) AS valor_total, ingerido_em
FROM STREAM(bronze_devolucoes);

-- Clientes: AUTO CDC com histórico (SCD tipo 2) a partir dos eventos do CRM
CREATE TEMPORARY VIEW clientes_eventos AS
SELECT * EXCEPT (_rescued_data, arquivo_origem, ingerido_em, sequencia), CAST(sequencia AS BIGINT) AS sequencia, CAST(data_evento AS TIMESTAMP) AS ts_evento
FROM STREAM(bronze_clientes_cdc);

CREATE OR REFRESH STREAMING TABLE silver_clientes
COMMENT "Clientes com histórico de mudanças (SCD tipo 2: __START_AT / __END_AT). Dados fictícios."
TBLPROPERTIES ("quality" = "silver");

CREATE FLOW clientes_cdc AS AUTO CDC INTO silver_clientes
FROM STREAM(clientes_eventos)
KEYS (cliente_id)
APPLY AS DELETE WHEN operacao = 'DELETE'
SEQUENCE BY sequencia
COLUMNS * EXCEPT (operacao, data_evento)
STORED AS SCD TYPE 2
TRACK HISTORY ON cidade, uf, segmento;
