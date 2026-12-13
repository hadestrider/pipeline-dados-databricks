# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver: limpeza, tipagem e qualidade
# MAGIC
# MAGIC Objetivo: transformar a Bronze em dados **confiáveis e reutilizáveis**:
# MAGIC tipos corretos, sem duplicados, domínios válidos e regras de negócio
# MAGIC aplicadas. Registros reprovados vão para quarentena (não somem).

# ---------------------------------------------------------------------------
# Parâmetros
# ---------------------------------------------------------------------------
CATALOGO = "catalogo_exemplo"
TABELA_BRONZE = f"{CATALOGO}.bronze.vendas_brutas"
TABELA_SILVER = f"{CATALOGO}.silver.vendas"
TABELA_QUARENTENA = f"{CATALOGO}.silver.vendas_quarentena"

# Domínios válidos (listas de exemplo)
STATUS_VALIDOS = ["concluida", "cancelada", "devolvida"]
CANAIS_VALIDOS = ["loja_fisica", "ecommerce", "marketplace"]


def obter_spark():
    """Retorna a SparkSession ativa (import local: compila sem PySpark)."""
    from pyspark.sql import SparkSession

    return SparkSession.active() or SparkSession.builder.getOrCreate()


def tratar_silver(tabela_bronze: str = TABELA_BRONZE,
                  tabela_silver: str = TABELA_SILVER,
                  tabela_quarentena: str = TABELA_QUARENTENA) -> None:
    """Aplica tipagem, deduplicação e regras de qualidade."""
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    spark = obter_spark()
    df = spark.table(tabela_bronze)

    # 1) Tipagem explícita e padronização de texto -------------------------
    df_tipado = (
        df
        .withColumn("id_venda", F.col("id_venda").cast("string"))
        .withColumn("data_venda", F.to_date(F.col("data_venda")))
        .withColumn("id_cliente", F.col("id_cliente").cast("string"))
        .withColumn("id_produto", F.col("id_produto").cast("string"))
        .withColumn("id_loja", F.col("id_loja").cast("string"))
        .withColumn("quantidade", F.col("quantidade").cast("int"))
        .withColumn("valor_unitario", F.col("valor_unitario").cast("decimal(18,2)"))
        .withColumn("percentual_desconto",
                    F.col("percentual_desconto").cast("decimal(5,2)"))
        .withColumn("status", F.lower(F.trim(F.col("status"))))
        .withColumn("canal", F.lower(F.trim(F.col("canal"))))
    )

    # Valor líquido calculado de forma transparente e auditável.
    df_tipado = df_tipado.withColumn(
        "valor_liquido",
        F.round(
            F.col("quantidade") * F.col("valor_unitario")
            * (F.lit(1) - F.coalesce(F.col("percentual_desconto"), F.lit(0)) / 100),
            2,
        ),
    )

    # 2) Deduplicação: uma linha por id_venda, a mais recente --------------
    janela = Window.partitionBy("id_venda").orderBy(F.col("_ingerido_em").desc())
    df_dedup = (
        df_tipado
        .withColumn("_rn", F.row_number().over(janela))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # 3) Regras de qualidade ------------------------------------------------
    # Cada regra vira uma coluna booleana; o motivo da rejeição é registrado.
    df_regras = (
        df_dedup
        .withColumn("_ok_chave", F.col("id_venda").isNotNull()
                    & (F.trim(F.col("id_venda")) != ""))
        .withColumn("_ok_data", F.col("data_venda").isNotNull())
        .withColumn("_ok_quantidade", F.col("quantidade") > 0)
        .withColumn("_ok_valor", F.col("valor_unitario") >= 0)
        .withColumn("_ok_desconto",
                    F.coalesce(F.col("percentual_desconto"), F.lit(0)).between(0, 100))
        .withColumn("_ok_status", F.col("status").isin(STATUS_VALIDOS))
        .withColumn("_ok_canal", F.col("canal").isin(CANAIS_VALIDOS))
    )

    condicao_aprovado = (
        F.col("_ok_chave") & F.col("_ok_data") & F.col("_ok_quantidade")
        & F.col("_ok_valor") & F.col("_ok_desconto")
        & F.col("_ok_status") & F.col("_ok_canal")
    )

    colunas_regra = [c for c in df_regras.columns if c.startswith("_ok_")]

    df_aprovados = df_regras.filter(condicao_aprovado).drop(*colunas_regra)
    df_reprovados = (
        df_regras.filter(~condicao_aprovado)
        .withColumn("_rejeitado_em", F.current_timestamp())
    )

    # 4) Escrita Delta -------------------------------------------------------
    # Exemplo com overwrite do recorte; em produção prefira MERGE INTO
    # (upsert por id_venda) para cargas incrementais idempotentes.
    (df_aprovados.write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(tabela_silver))

    (df_reprovados.write.format("delta").mode("append")
     .option("mergeSchema", "true").saveAsTable(tabela_quarentena))

    print(f"Silver: {df_aprovados.count()} aprovados | "
          f"Quarentena: {df_reprovados.count()} reprovados")


if __name__ == "__main__":
    tratar_silver()
