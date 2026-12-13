# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — Gold: modelagem dimensional (star schema)
# MAGIC
# MAGIC Objetivo: entregar dados **prontos para BI**: uma tabela fato de vendas
# MAGIC cercada por dimensões (tempo, produto, cliente e loja). É esta camada
# MAGIC que o Power BI (ou qualquer ferramenta SQL) consome.
# MAGIC
# MAGIC O DDL completo está em `sql/modelagem_dimensional.sql`.

# ---------------------------------------------------------------------------
# Parâmetros
# ---------------------------------------------------------------------------
CATALOGO = "catalogo_exemplo"
TABELA_SILVER = f"{CATALOGO}.silver.vendas"
SCHEMA_GOLD = f"{CATALOGO}.gold"


def obter_spark():
    """Retorna a SparkSession ativa (import local: compila sem PySpark)."""
    from pyspark.sql import SparkSession

    return SparkSession.active() or SparkSession.builder.getOrCreate()


def construir_dim_tempo(spark, schema_gold: str = SCHEMA_GOLD) -> None:
    """Dimensão tempo gerada por calendário (uma linha por dia)."""
    # Gera datas de exemplo; ajuste o intervalo ao seu histórico.
    spark.sql(f"""
        CREATE OR REPLACE TABLE {schema_gold}.dim_tempo AS
        SELECT
            CAST(date_format(data, 'yyyyMMdd') AS INT) AS sk_tempo,
            data                                        AS data,
            YEAR(data)                                  AS ano,
            QUARTER(data)                               AS trimestre,
            MONTH(data)                                 AS mes,
            date_format(data, 'MMMM')                   AS nome_mes,
            DAY(data)                                   AS dia,
            date_format(data, 'EEEE')                   AS dia_semana,
            CASE WHEN dayofweek(data) IN (1, 7)
                 THEN TRUE ELSE FALSE END               AS fim_de_semana
        FROM (
            SELECT explode(sequence(DATE '2023-01-01', DATE '2027-12-31',
                                    INTERVAL 1 DAY)) AS data
        )
    """)


def construir_dimensoes(spark, tabela_silver: str = TABELA_SILVER,
                        schema_gold: str = SCHEMA_GOLD) -> None:
    """Dimensões a partir dos cadastros já tratados na Silver.

    Em um cenário real, produto/cliente/loja viriam de tabelas Silver
    próprias (cadastros), com SCD Tipo 2 quando o histórico importa.
    Aqui, derivamos dos IDs presentes nas vendas apenas como exemplo.
    """
    for dimensao, chave in [
        ("dim_produto", "id_produto"),
        ("dim_cliente", "id_cliente"),
        ("dim_loja", "id_loja"),
    ]:
        spark.sql(f"""
            CREATE OR REPLACE TABLE {schema_gold}.{dimensao} AS
            SELECT DISTINCT
                {chave} AS {chave},
                -- Atributos descritivos viriam do cadastro correspondente.
                CAST(NULL AS STRING) AS descricao_exemplo
            FROM {tabela_silver}
            WHERE {chave} IS NOT NULL
        """)


def construir_fato_vendas(spark, tabela_silver: str = TABELA_SILVER,
                          schema_gold: str = SCHEMA_GOLD) -> None:
    """Fato de vendas: grão = um item de venda (id_venda)."""
    spark.sql(f"""
        CREATE OR REPLACE TABLE {schema_gold}.fato_vendas AS
        SELECT
            v.id_venda,
            CAST(date_format(v.data_venda, 'yyyyMMdd') AS INT) AS sk_tempo,
            v.id_produto,
            v.id_cliente,
            v.id_loja,
            v.canal,
            v.status,
            v.quantidade,
            v.valor_unitario,
            v.percentual_desconto,
            v.valor_liquido
        FROM {tabela_silver} v
        -- Integridade: só entra na Gold o que casa com as dimensões.
        INNER JOIN {schema_gold}.dim_tempo t
            ON t.sk_tempo = CAST(date_format(v.data_venda, 'yyyyMMdd') AS INT)
    """)


def construir_gold() -> None:
    """Executa a construção completa da camada Gold."""
    spark = obter_spark()
    construir_dim_tempo(spark)
    construir_dimensoes(spark)
    construir_fato_vendas(spark)
    print("Gold construída: dim_tempo, dim_produto, dim_cliente, "
          "dim_loja e fato_vendas.")


if __name__ == "__main__":
    construir_gold()
