select contrato_id, reserva_id, placa, agencia_devolucao, data_devolucao, km_rodados, nivel_combustivel, teve_avaria, valor_total
from {{ source('lakehouse', 'silver_devolucoes') }}
qualify row_number() over (partition by reserva_id order by data_devolucao desc) = 1
