-- Uma linha por reserva (o DQX marca duplicidades como alerta; aqui ficamos com a mais recente)
select
    reserva_id, cliente_id, agencia_retirada, agencia_devolucao, grupo_id, canal, status,
    data_reserva, data_retirada, data_devolucao_prevista, diarias, valor_diaria,
    round(diarias * valor_diaria, 2) as valor_previsto
from {{ source('lakehouse', 'reservas_validadas') }}
qualify row_number() over (partition by reserva_id order by data_reserva desc) = 1
