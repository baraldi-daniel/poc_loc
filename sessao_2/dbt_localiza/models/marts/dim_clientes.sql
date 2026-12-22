with historico as (
    select cliente_id, count(*) as versoes, min(__START_AT) as primeiro_registro
    from {{ source('lakehouse', 'silver_clientes') }}
    group by cliente_id
)
select c.cliente_id, c.cidade, c.uf, c.segmento, c.vigente_desde, h.primeiro_registro, h.versoes,
       h.versoes > 1 as mudou_cadastro
from {{ ref('stg_clientes') }} c
join historico h using (cliente_id)
