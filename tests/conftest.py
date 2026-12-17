import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.config import COLUNAS_ORIGEM


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("ab-testes").config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false").config("spark.driver.bindAddress", "127.0.0.1").config("spark.driver.host", "127.0.0.1").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture
def origem(spark):
    """Fábrica de origem: origem([(segmento, telefone, contrato, dbm, data, os), ...])."""

    def fabrica(linhas, nome="ARQ"):
        rows = [(s, t, c, d, dia, os_, f"{nome}_{os_}_{dia.replace('-', '')}.txt", "/p", "2026-06-20") for s, t, c, d, dia, os_ in linhas]
        df = spark.createDataFrame(rows, ", ".join(f"{c} string" for c in COLUNAS_ORIGEM))
        return df.withColumn("data", F.col("data").cast("date"))

    return fabrica


def tuplas(df, *colunas):
    return sorted(tuple(r[c] for c in colunas) for r in df.select(*colunas).collect())


def unidades_movel(n, dia="2026-06-03", os_="OS01", prefixo="U"):
    return [("movel", f"{prefixo}T{i:03d}", f"{prefixo}C{i:03d}", f"{prefixo}D{i:03d}", dia, os_) for i in range(n)]
