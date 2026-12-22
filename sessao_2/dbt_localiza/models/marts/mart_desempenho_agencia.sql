-- Desempenho mensal por agência: volume, no-show, cancelamento, receita e km
select
    date_trunc('MONTH', f.data_reserva) as mes, a.regiao, a.uf, a.agencia,
    count(*) as reservas,
    round(avg(case when f.status = 'No-show' then 1.0 else 0.0 end), 4) as taxa_no_show,
    round(avg(case when f.status = 'Cancelada' then 1.0 else 0.0 end), 4) as taxa_cancelamento,
    round(sum(f.receita_realizada), 2) as receita_realizada,
    round(sum(f.receita_realizada) / nullif(sum(case when f.status = 'Concluída' then 1 end), 0), 2) as ticket_medio,
    round(avg(f.km_rodados), 0) as km_medio,
    round(avg(case when f.devolucao_em_outra_agencia then 1.0 else 0.0 end), 4) as taxa_devolucao_outra_agencia
from {{ ref('fct_locacoes') }} f
join {{ ref('dim_agencias') }} a on a.agencia_id = f.agencia_retirada
group by all
