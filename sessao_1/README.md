# Sessão 1 · Da tabela ao agente: camada semântica → metric views → Unity Ontology → Genie → App → MCP

Um notebook (`notebooks/Localiza_Unity_Ontology`) que, com **Run all**, monta de ponta a ponta:

| Parte | O que faz | Onde ver |
|---|---|---|
| 1 | **Dados**: usa as tabelas do schema escolhido ou, se estiver vazio, gera dados fictícios de locação (agências, frota, reservas, contratos, manutenção, seminovos, gestão de frotas) | Catalog |
| 2 | **Camada semântica**: descrições, chaves primárias/estrangeiras e máscara LGPD | Catalog → tabela/coluna |
| 3 | **Metric views**: métricas oficiais (receita de locação, diária média, utilização da frota, no-show, margem de seminovos…) | Catalog / Ontology |
| 4 | **Unity Ontology**: domínio, subdomínios, tags governadas, certificação, glossário (Pages) e fila de revisão | Discover → Ontology |
| 5 | **Genie**: agente do domínio sobre as métricas oficiais | Genie |
| 6 | **App** `localiza-ontologia` · *Pergunte aos dados*: responde com o **Genie One via MCP** e mostra as definições oficiais do Unity Ontology em ~2 s | Compute → Apps |
| 7 | **MCP**: o MCP gerenciado do Genie One e um **MCP próprio** hospedado em app, o 🔎 **Detetive de Carros** (`mcp-localiza-ontologia`): busca por descrição ou foto → laudo, grupos para alugar, disponibilidade por agência, cotação e seminovos | AI Playground / Claude / Cursor |

## Como rodar

1. No workspace, crie um **Git folder** deste repositório (ou importe a pasta `sessao_1`). Mantenha a estrutura: `notebooks/`, `app/` e `mcp/` lado a lado.
2. Abra `sessao_1/notebooks/Localiza_Unity_Ontology`, ajuste os parâmetros no topo e clique em **Run all**:
   - `catalogo` / `schema`: onde ficam os dados (padrão `localiza.locacao`; o catálogo é criado se não existir);
   - `dados`: `auto` (gera fictícios se o schema estiver vazio), `ficticios` ou `existentes` (tabelas da Localiza: a IA escreve as descrições que faltam e propõe metric views e glossário como rascunho);
   - `dominio` / `dominio_id`: nome do domínio no Unity Ontology;
   - `local_armazenamento`: só se o catálogo precisar ser criado e o metastore não tiver storage padrão;
   - `criar_app`: publica o app e o MCP.
3. Pode rodar quantas vezes quiser: nada é duplicado.

## Detetive de Carros (MCP) no AI Playground

1. **Playground → Tools → Add tools → MCP Servers → Custom MCP Server** → escolha o app `mcp-localiza-ontologia`.
2. Peça, por exemplo:
   - *"Preciso de um SUV automático para 5 pessoas em Belo Horizonte por 7 dias, até R$ 250 a diária"*
   - *"Quero comprar um compacto até 70 mil com menos de 60 mil km em SP"*
   - anexe a **foto de um carro** e pergunte *"tem algo parecido para alugar ou comprar?"*

## Requisitos

- Unity Catalog, serverless e Unity Ontology habilitados no workspace.
- Permissão para criar tag policies e domínios (a conta tem limite de domínios).
- Para o MCP: `EXECUTE` em `system.ai.genie_one_mcp`, `USE CATALOG` em `system` e `USE SCHEMA` em `system.ai`.

> Dados de demonstração são **fictícios**.
