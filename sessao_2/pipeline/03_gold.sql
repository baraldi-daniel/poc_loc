-- =====================================================================================
-- GOLD · visões prontas para consumo (materialized views, atualização incremental)
-- =====================================================================================

CREATE OR REFRESH MATERIALIZED VIEW gold_reservas_dia
COMMENT "Reservas, diárias e receita prevista por dia, agência e canal. Dados fictícios."
AS SELECT date(r.data_reserva) AS dia, a.regiao, a.uf, a.nome AS agencia, r.canal,
          count(*) AS reservas, sum(r.diarias) AS diarias, round(sum(r.diarias * r.valor_diaria), 2) AS receita_prevista,
          avg(CASE WHEN r.status = 'No-show' THEN 1.0 ELSE 0.0 END) AS taxa_no_show
FROM silver_reservas r JOIN ref_agencias a ON a.agencia_id = r.agencia_retirada
WHERE r.valor_diaria > 0
GROUP BY ALL;
