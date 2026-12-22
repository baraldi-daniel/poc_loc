-- Teste singular: nenhuma locação pode ter receita realizada negativa
select reserva_id, receita_realizada from {{ ref('fct_locacoes') }} where receita_realizada < 0
