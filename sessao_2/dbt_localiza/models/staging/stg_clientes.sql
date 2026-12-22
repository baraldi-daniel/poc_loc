-- Versão atual de cada cliente (SCD tipo 2: __END_AT nulo)
select cliente_id, cidade, uf, segmento, __START_AT as vigente_desde
from {{ source('lakehouse', 'silver_clientes') }}
where __END_AT is null
