-- Databricks notebook source
-- MAGIC %md
-- MAGIC <img src="https://raw.githubusercontent.com/lcpassuncao/poc_loc/main/images/localiza_logo.png">

-- COMMAND ----------

-- MAGIC %md
-- MAGIC
-- MAGIC ##### Controle de Versão do Código (Pipeline)
-- MAGIC
-- MAGIC | versão | data | autor | e-mail | alterações |
-- MAGIC | --- | --- | --- | --- | --- |
-- MAGIC | 1.0 | 08-dez-2026 | Luis Assunção | luis.assuncao@databricks.com | Primeira versão  |

-- COMMAND ----------

-- MAGIC %md
-- MAGIC | Item | Descrição |
-- MAGIC | --- | --- |
-- MAGIC | **Objetivo Pipeline** | Criação da Estrutura dos Catálogos e Schemas |
-- MAGIC | **Camada** | Governança de Dados |
-- MAGIC | **Databricks Run Time** | DBR 15.4 LTS |
-- MAGIC | **Linguagem** | SQL |
-- MAGIC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Criação dos Catálogos

-- COMMAND ----------

create catalog if not exists bronze COMMENT 'Camada Bronze - Dados não tratados';
create catalog if not exists silver COMMENT 'Camada Silver - Dados enriquecidos';
create catalog if not exists gold COMMENT 'Camada Gold - Dados de Negócio';



-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Criação dos Schemas / Databases
-- MAGIC #### Camada BRONZE - separado por sistema de origem

-- COMMAND ----------

use catalog bronze;


create schema if not exists salesforce COMMENT 'Dados do sistema SALESFORCE';

create schema if not exists sap COMMENT 'Dados do sistema SAP';




-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Criação dos Schemas / Databases
-- MAGIC #### Camada SILVER - separado por sistema de origem

-- COMMAND ----------

use catalog silver;


create schema if not exists salesforce COMMENT 'Dados do sistema SALESFORCE';

create schema if not exists sap COMMENT 'Dados do sistema SAP';



-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Criação dos Schemas / Databases
-- MAGIC #### Camada GOLD - separado por domínio de dados / departamento

-- COMMAND ----------

use catalog gold;

create SCHEMA if not exists corporativo;
create SCHEMA if not exists diretoria;
create SCHEMA if not exists clinica;
create SCHEMA if not exists operacao;
create SCHEMA if not exists financeiro;
create SCHEMA if not exists comercial;
create SCHEMA if not exists contabil;
create SCHEMA if not exists rh;
create SCHEMA if not exists fiscal;
create SCHEMA if not exists marketing;


