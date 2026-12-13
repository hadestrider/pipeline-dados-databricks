# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze: ingestão bruta de vendas
# MAGIC
# MAGIC Objetivo: trazer os dados da fonte **sem transformar o conteúdo**,
# MAGIC apenas acrescentando metadados de ingestão. A Bronze é a "foto" fiel
# MAGIC da fonte: se algo der errado depois, é daqui que reprocessamos.
# MAGIC
# MAGIC - Formato de destino: Delta Lake
# MAGIC - Estratégia: append por lote (histórico imutável)
# MAGIC - Dados de exemplo: nenhum dado real é usado neste projeto.

# ---------------------------------------------------------------------------
# Parâmetros (ajuste para o seu workspace / Unity Catalog)
# ---------------------------------------------------------------------------
CATALOGO = "catalogo_exemplo"
SCHEMA_BRONZE = "bronze"
TABELA_BRONZE = f"{CATALOGO}.{SCHEMA_BRONZE}.vendas_brutas"

# Caminho de origem de exemplo (volume, ADLS, S3 ou DBFS, conforme o ambiente)
CAMINHO_ORIGEM = "/Volumes/catalogo_exemplo/bronze/landing/vendas/"


def obter_spark():
    """Retorna a SparkSession ativa.

    O import fica dentro da função para o arquivo compilar fora do
    Databricks (ex.: revisão de código, CI sem cluster).
    """
    from pyspark.sql import SparkSession

    return SparkSession.active() or SparkSession.builder.getOrCreate()


def ingerir_bronze(caminho_origem: str = CAMINHO_ORIGEM,
                   tabela_destino: str = TABELA_BRONZE) -> None:
    """Lê os arquivos da fonte e grava na Bronze com metadados.

    Em produção, considere Auto Loader (cloudFiles) para ingestão
    incremental e detecção automática de novos arquivos.
    """
    from pyspark.sql import functions as F

    spark = obter_spark()

    # Leitura bruta: inferimos pouco e convertemos quase nada aqui.
    # Tipagem de verdade é responsabilidade da Silver.
    df_bruto = (
        spark.read
        .format("json")  # troque por csv/parquet conforme a fonte
        .option("multiLine", "true")
        .load(caminho_origem)
    )

    # Metadados de ingestão: essenciais para auditoria e reprocessamento.
    df_bronze = (
        df_bruto
        .withColumn("_ingerido_em", F.current_timestamp())
        .withColumn("_arquivo_origem", F.input_file_name())
        .withColumn("_lote", F.date_format(F.current_timestamp(), "yyyyMMddHHmmss"))
    )

    # Append: a Bronze nunca sobrescreve o passado.
    # mergeSchema permite evoluir o schema da fonte sem quebrar o pipeline.
    (
        df_bronze.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(tabela_destino)
    )

    print(f"Bronze atualizada: {tabela_destino} "
          f"({df_bronze.count()} registros neste lote)")


if __name__ == "__main__":
    # No Databricks, execute esta célula/notebook após ajustar os parâmetros.
    # Fora do Databricks o arquivo apenas compila; a execução exige Spark.
    ingerir_bronze()
