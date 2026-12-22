-- =====================================================================================
-- BRONZE · ingestão incremental de arquivos com Auto Loader (read_files em STREAM)
-- Cada arquivo novo na landing é lido uma única vez; colunas novas entram sozinhas
-- (schema evolution) e o que não encaixa vai para _rescued_data.
-- Parâmetros do pipeline: landing (caminho do volume)
-- =====================================================================================

CREATE OR REFRESH STREAMING TABLE bronze_reservas
COMMENT "Reservas do site, app e agências (JSON), como chegaram. Dados fictícios."
TBLPROPERTIES ("quality" = "bronze")
AS SELECT *, _metadata.file_path AS arquivo_origem, current_timestamp() AS ingerido_em
FROM STREAM read_files('${landing}/reservas', format => 'json', schemaEvolutionMode => 'addNewColumns');

CREATE OR REFRESH STREAMING TABLE bronze_devolucoes
COMMENT "Check-in de devolução nas agências (CSV). Dados fictícios."
TBLPROPERTIES ("quality" = "bronze")
AS SELECT *, _metadata.file_path AS arquivo_origem, current_timestamp() AS ingerido_em
FROM STREAM read_files('${landing}/devolucoes', format => 'csv', header => true, inferColumnTypes => true);

CREATE OR REFRESH STREAMING TABLE bronze_clientes_cdc
COMMENT "Eventos de CDC do CRM de clientes (INSERT, UPDATE, DELETE). Dados fictícios."
TBLPROPERTIES ("quality" = "bronze")
AS SELECT *, _metadata.file_path AS arquivo_origem, current_timestamp() AS ingerido_em
FROM STREAM read_files('${landing}/clientes_cdc', format => 'json');

-- Cadastros pequenos: leitura completa (materialized view)
CREATE OR REFRESH MATERIALIZED VIEW ref_agencias
COMMENT "Agências (cidade, UF, região, tipo). Dados fictícios."
AS SELECT * FROM read_files('${landing}/referencia/agencias.csv', format => 'csv', header => true, inferColumnTypes => true);

CREATE OR REFRESH MATERIALIZED VIEW ref_grupos
COMMENT "Grupos de carro e diária de tabela. Dados fictícios."
AS SELECT * FROM read_files('${landing}/referencia/grupos.csv', format => 'csv', header => true, inferColumnTypes => true);
