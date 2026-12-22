{{ config(materialized='incremental', unique_key='reserva_id', incremental_strategy='merge') }}

-- Fato de locações: reserva + devolução (quando houver). Incremental por MERGE.
select
    r.reserva_id, r.cliente_id, r.agencia_retirada, coalesce(d.agencia_devolucao, r.agencia_devolucao) as agencia_devolucao,
    r.grupo_id, g.categoria, r.canal, r.status,
    r.data_reserva, date(r.data_reserva) as dia_reserva, r.data_retirada, r.data_devolucao_prevista, d.data_devolucao,
    r.diarias, r.valor_diaria, r.valor_previsto,
    case when r.status = 'Concluída' then coalesce(d.valor_total, r.valor_previsto) else 0 end as receita_realizada,
    d.km_rodados, d.teve_avaria,
    round((unix_timestamp(d.data_devolucao) - unix_timestamp(r.data_devolucao_prevista)) / 3600, 1) as atraso_horas,
    r.agencia_retirada <> coalesce(d.agencia_devolucao, r.agencia_devolucao) as devolucao_em_outra_agencia,
    current_timestamp() as atualizado_em
from {{ ref('stg_reservas') }} r
left join {{ ref('stg_devolucoes') }} d using (reserva_id)
left join {{ source('lakehouse', 'ref_grupos') }} g using (grupo_id)
{% if is_incremental() %}
where r.data_reserva >= (select max(data_reserva) - interval 45 days from {{ this }})
{% endif %}
