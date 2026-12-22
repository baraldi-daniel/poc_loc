# Sessão 2 · Engenharia de dados de ponta a ponta

Um notebook (`notebooks/Localiza_Engenharia_de_Dados`) que, com **Run all**, monta e executa — usando os **cadastros da Sessão 1** (`localiza.locacao`: agências, grupos de carro, clientes e frota):

| Parte | O que faz | Onde ver |
|---|---|---|
| 1 | **Apps da Sessão 1** publicados de novo com outros nomes e tamanho **Large**: *Pergunte aos dados* (Genie One via MCP) e o MCP *Detetive de Carros* | Compute → Apps |
| 2 | **Fontes**: reservas (JSON), devoluções (CSV) e CDC do CRM de clientes gravados na **landing no S3** | S3 · Catalog → Volumes |
| 3 | **Ingestão de arquivos do S3 com Auto Loader**: como subir os CSVs de exemplo, `read_files`, `COPY INTO` e Auto Loader com **evolução de schema** | Notebook |
| 4 | **Jobs e orquestração (sem declarativo)**: Job com notebooks — Auto Loader, PySpark e **CDC com MERGE** — com condição, *task values*, retries, gatilho por arquivo e notificações | Jobs & Pipelines |
| 5 | **Pipeline declarativo (Lakeflow)**: o mesmo fluxo em bronze → silver → gold com **AUTO CDC** (SCD 2), e a comparação AUTO CDC × MERGE | Jobs & Pipelines |
| 6 | **Qualidade no pipeline**: métricas das expectations | Jobs & Pipelines |
| 7 | **DQX**: regras sem IA com quarentena, profiler e **DQX com GenAI** (regras descritas em português); **Job de orquestração**: notebook → pipeline → DQX → condição → alerta | Catalog · Jobs |
| 8 | **Monitoramento de qualidade**: Lakehouse Monitoring (perfil e drift) + detecção de anomalias | Catalog → Quality |
| 9 | **Consumo**: system tables — execuções, custos (DBUs e US$), consultas, linhagem e auditoria | Notebook / SQL |
| 10 | **dbt** (à parte): staging → marts, `fct_locacoes` incremental (MERGE), testes e `persist_docs` no UC, como **tarefa dbt serverless** | Jobs & Pipelines |
| 11 | **Kafka**: telemetria dos carros — leitura do tópico, janela de tempo e entrada no pipeline declarativo (modo real ou simulado) | Notebook · Pipeline |
| 12 | **Spark Real-Time Mode → Lakebase**: alerta de excesso de velocidade gravado no Postgres em milissegundos (cluster clássico só pelo tempo da demo) | Jobs · Lakebase |
| 13 | **Zerobus**: eventos do app do cliente gravados direto em Delta, sem broker (SDK Python; também aceita produtor Kafka) | Catalog |

Todos os dados são **fictícios**.

## Estrutura

```
sessao_2/
├── notebooks/Localiza_Engenharia_de_Dados   ← rode este
├── landing_exemplo/devolucoes/               ← CSVs para você subir no S3 (evolução de schema)
├── jobs/                                     ← notebooks das tarefas dos Jobs
│   ├── 01_gerar_lote.py          lote novo na landing (e telemetria, depois da Parte 11)
│   ├── 06_ingestao_autoloader.py Auto Loader com addNewColumns (retry no Job)
│   ├── 07_transformacao.py       PySpark + MERGE (reservas e CDC de clientes)
│   ├── 02_validar_dqx.py / 03_alerta_qualidade.py
│   └── 05_tempo_real.py          Spark Real-Time Mode → Lakebase
├── pipeline/                                 ← pipeline declarativo (SQL + Python)
│   ├── 01_bronze_arquivos.sql · 02_silver.sql · 03_gold.sql
│   └── 04_kafka_bronze.py · 05_kafka_telemetria.sql   (entram na Parte 11)
├── dbt_localiza/                             ← projeto dbt (staging, marts, testes)
└── lib/localiza_eng.py                       ← gerador de dados, regras DQX e Lakebase
```

## Como rodar

1. Rode a **Sessão 1** antes (dados, glossário e Genie usados pelos apps).
2. No workspace, use o **Git folder** deste repositório (a pasta `sessao_1` precisa estar ao lado da `sessao_2`).
3. Abra `sessao_2/notebooks/Localiza_Engenharia_de_Dados`, ajuste os widgets e clique em **Run all**:
   - **`00`**: `nao` faz o Run all parar antes da Parte 10 (dbt, Kafka, Real-Time Mode e Zerobus ficam para rodar à mão);
   - `landing_s3`: a pasta `landing` no S3 (padrão `s3://baraldibucketext/localiza_landing`); precisa de uma external location que cubra o caminho;
   - `origem_cadastros` / `dominio`: onde está a Sessão 1;
   - `app_nome` / `mcp_nome`: nomes novos dos apps da Sessão 1;
   - `kafka_modo`: `simulado` (padrão) ou `kafka` com `kafka_bootstrap`, `kafka_topico` e um secret scope com `kafka_usuario` / `kafka_senha`;
   - `lakebase`: projeto Lakebase usado como destino do Real-Time Mode; `rtm_minutos`: por quanto tempo o RTM roda (0 = pula);
   - `modelo_dqx`: modelo do DQX com IA (precisa aceitar `temperature`);
   - `recomecar`: `sim` apaga o que a sessão criou (inclusive os arquivos da landing) e recomeça do lote 1.

## Subindo arquivos no S3 (Parte 3)

Suba **um de cada vez** os CSVs de `landing_exemplo/devolucoes/` na pasta `devolucoes/` da landing e rode a célula do Auto Loader depois de cada um:

```
aws s3 cp devolucoes_balcao_1.csv                    s3://baraldibucketext/localiza_landing/devolucoes/
aws s3 cp devolucoes_balcao_2_com_nota_cliente.csv   s3://baraldibucketext/localiza_landing/devolucoes/
```

O segundo traz a coluna nova `nota_cliente`: o Auto Loader para, registra o schema novo e, no reinício, a coluna entra em `bronze_nb_devolucoes`.
Também dá para subir pela tela do volume `landing` no Catalog (**Upload to this volume**).

## Para economizar

- Os gatilhos dos Jobs são criados **pausados**; o pipeline é **triggered** e serverless.
- O Lakebase escala a zero; o cluster do Real-Time Mode só existe durante a demonstração.
- Os apps são **Large** e não desligam sozinhos: pare na tela do app quando não estiver usando.
