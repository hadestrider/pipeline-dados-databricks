# Pipeline de Dados no Databricks — Arquitetura Medalhão

> Projeto de portfólio de engenharia de dados. Todos os dados são **fictícios / de exemplo** — nenhum dado real de cliente, empresa ou pessoa é utilizado.

## Problema

Times de negócio precisam de dados de vendas confiáveis, atualizados e prontos para análise, mas as fontes chegam em formatos heterogêneos (arquivos, APIs, bancos transacionais), com duplicados, nulos, tipos inconsistentes e regras de negócio que mudam com o tempo. Sem uma arquitetura clara, cada analista trata os dados de um jeito, os números divergem entre relatórios e ninguém sabe qual é a "versão da verdade".

## Solução

Um pipeline em **arquitetura medalhão (Bronze → Silver → Gold)** no Databricks, com Delta Lake:

- **Bronze** — ingestão bruta e imutável, o mais próximo possível da fonte, com metadados de ingestão (data/hora, arquivo de origem, lote).
- **Silver** — limpeza, tipagem, deduplicação, padronização e regras de qualidade; dados confiáveis e reutilizáveis.
- **Gold** — modelagem dimensional (star schema) otimizada para BI: fato de vendas e dimensões de tempo, produto, cliente e loja.

A orquestração é exemplificada com uma DAG do Apache Airflow, e a qualidade é protegida por testes automatizados em Python puro.

## Stack

| Camada | Tecnologia |
|---|---|
| Plataforma | Databricks (Spark / PySpark) |
| Formato de tabela | Delta Lake |
| Linguagens | Python (PySpark), SQL |
| Orquestração | Apache Airflow (exemplo) |
| Qualidade | Testes em Python puro (`tests/`) |
| BI (consumo da Gold) | Power BI / qualquer ferramenta SQL |

## Arquitetura

```mermaid
flowchart LR
    A[Fontes<br/>arquivos · APIs · bancos] --> B[Bronze<br/>ingestão bruta<br/>Delta]
    B --> C[Silver<br/>limpeza · tipagem<br/>deduplicação · qualidade]
    C --> D[Gold<br/>star schema<br/>fato + dimensões]
    D --> E[BI e análises<br/>Power BI · SQL]
    F[Airflow] -. orquestra .-> B
    F -. orquestra .-> C
    F -. orquestra .-> D
```

## Estrutura do repositório

```text
pipeline-dados-databricks/
├── notebooks/
│   ├── 01_bronze_ingestao.py      # ingestão bruta para a camada Bronze
│   ├── 02_silver_tratamento.py    # limpeza, tipagem e qualidade (Silver)
│   └── 03_gold_modelagem.py       # modelagem dimensional (Gold)
├── sql/
│   └── modelagem_dimensional.sql  # DDL do star schema (fato e dimensões)
├── airflow/
│   └── dag_pipeline_vendas.py     # exemplo de DAG de orquestração
└── tests/
    └── test_qualidade_dados.py    # testes de qualidade (Python puro)
```

## Como rodar / adaptar no Databricks

1. Crie um workspace Databricks (ou use o Databricks Community / Free Edition para estudo).
2. Faça upload dos arquivos de `notebooks/` como notebooks Python, ou conecte este repositório via **Databricks Git Folders**.
3. Ajuste os parâmetros no topo de cada notebook (catálogo, schema, caminhos de origem). Os valores atuais são exemplos (`catalogo_exemplo`, `bronze`, `silver`, `gold`).
4. Execute na ordem: `01_bronze_ingestao` → `02_silver_tratamento` → `03_gold_modelagem`.
5. Opcionalmente, agende a sequência com Databricks Workflows ou adapte a DAG em `airflow/` para o seu orquestrador.

> Os scripts foram escritos para **compilar fora do Databricks** (`python3 -m py_compile`): os imports de PySpark ficam dentro das funções, então dá para revisar a lógica sem um cluster. A execução completa exige um ambiente Spark/Databricks.

### Testes de qualidade (sem cluster)

```bash
python3 tests/test_qualidade_dados.py
```

## Qualidade de dados

Regras aplicadas na Silver e cobertas por testes:

- **Chave de negócio obrigatória** — registros sem `id_venda` são rejeitados/quarentenados.
- **Deduplicação** — uma linha por `id_venda`, mantendo o registro mais recente.
- **Tipagem explícita** — datas, valores monetários e quantidades convertidos com schema definido.
- **Domínios válidos** — status e canal restritos a listas conhecidas.
- **Faixas plausíveis** — quantidade > 0, valor >= 0, desconto entre 0% e 100%.
- **Integridade referencial** — chaves de dimensão existentes na Gold (ver SQL).

Em produção, registros reprovados devem ir para uma tabela de **quarentena** com o motivo da rejeição, nunca serem descartados silenciosamente.

## Próximos passos

- [ ] Ingestão incremental com Auto Loader / `MERGE INTO` (upsert) na Bronze e Silver
- [ ] Expectativas de qualidade com Delta Live Tables / Lakeflow Declarative Pipelines
- [ ] CDC (Change Data Capture) e SCD Tipo 2 nas dimensões
- [ ] CI/CD com Databricks Asset Bundles e testes em pipeline
- [ ] Observabilidade: métricas de volume, atraso e taxa de rejeição por lote
- [ ] Governança com Unity Catalog (catálogos, permissões e linhagem)

## Aviso

Projeto educacional/de portfólio. Nomes de tabelas, valores e registros são exemplos inventados. Adapte schemas, regras e permissões ao seu contexto antes de qualquer uso em produção.
