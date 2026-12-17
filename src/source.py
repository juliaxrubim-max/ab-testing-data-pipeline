"""Leitura da origem (CSV sintético). Em produção seria uma tabela; o contrato de colunas é o mesmo."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import COLUNAS_ORIGEM


def le_origem(spark: SparkSession, caminho: str) -> DataFrame:
    df = spark.read.csv(caminho, header=True, inferSchema=False)
    faltando = set(COLUNAS_ORIGEM) - set(df.columns)
    if faltando:
        raise ValueError(f"Colunas ausentes na origem: {sorted(faltando)}")
    return df.select(*COLUNAS_ORIGEM).withColumn("data", F.col("data").cast("date"))
