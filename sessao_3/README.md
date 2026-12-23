# Sessão 3 · Governança de dados com Unity Catalog

Um notebook (`notebooks/Localiza_Governanca`) que, com **Run all**, usa os **dados da Sessão 1** (agências, clientes, reservas e contratos de locação) e mostra **um exemplo simples para cada tema**.
As tabelas da Sessão 1 **não são alteradas**: o notebook copia as quatro para o schema de destino e aplica tudo nas cópias.

| Parte | Tema | Exemplo |
|---|---|---|
| 1 | Catálogo de dados | dono, descrições de tabela e coluna, chaves primárias e estrangeiras |
| 2 | Linhagem de dados | cópias vindas da Sessão 1 e a view `vw_receita_regional` (aba Lineage e `system.access.table_lineage`) |
| 3 | Indicadores de uso | tabelas mais usadas do catálogo, por quantos usuários e quando |
| 4 | Rastreabilidade (logs) | quem fez o quê no catálogo (`system.access.audit`) e histórico da tabela (`DESCRIBE HISTORY`) |
| 5 | Mecanismo de pesquisa | busca por nome, descrição e tag em tabelas e colunas |
| 6 | TAGs governadas | `localiza_sensibilidade` (público, interno, confidencial, restrito) + certificação da tabela de contratos |
| 7 | Data Classification | liga a classificação automática de dados pessoais no catálogo (resultados em até 24 h) |
| 8 | CLS · segurança por coluna | máscara de documento (CPF/CNPJ) e e-mail |
| 9 | RLS · segurança por linha | cada usuário vê só os clientes da sua região (tabela `acesso_regional`) |
| 10 | Data Quality no pipeline | pipeline declarativo com *expectations* sobre os contratos |
| 11 | DQX | regras escritas à mão com quarentena (sem IA) e regras geradas por GenAI a partir de um texto em português |
| 12 | Lakehouse Monitoring | perfil dos dados: completude, nulos, distintos, mínimo e máximo por coluna, com dashboard |

## Como rodar

1. Rode a **Sessão 1** antes (as tabelas `agencias`, `clientes`, `reservas` e `contratos_locacao` precisam existir).
2. Abra `sessao_3/notebooks/Localiza_Governanca` com **Serverless** e clique em **Run all** (cerca de 10 minutos; a primeira análise do monitor é a parte mais demorada).
3. Widgets:
   - `catalogo_origem` / `schema_origem`: onde estão os dados da Sessão 1 (padrão `localiza.locacao`);
   - `catalogo` / `schema`: onde a governança é aplicada (catálogo vazio = o mesmo da Sessão 1; schema padrão `governanca`);
   - `grupo_acesso_total`: grupo que vê documento e e-mail e todas as regiões (quem não está nele vê mascarado);
   - `regiao_usuario`: a região que você enxerga no exemplo de RLS;
   - `tag_sensibilidade`: nome da tag governada (criar tag governada exige permissão na conta);
   - `classificacao`: liga o Data Classification no catálogo, só para o schema de destino (exige ser dono do catálogo ou ter `MANAGE`);
   - `termo_pesquisa`: termo da Parte 5;
   - `modelo_dqx`: modelo do DQX com GenAI (precisa aceitar `temperature`; o padrão `databricks-claude-sonnet-4-6` aceita);
   - `recomecar`: `sim` apaga o schema de destino, o pipeline e o monitor e recria tudo.
4. Pode rodar de novo quantas vezes quiser: nada é duplicado. Se o Python reiniciar, rode a **Parte 0** antes de continuar.
