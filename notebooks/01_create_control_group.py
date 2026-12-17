"""Notebook 1: cria e persiste o grupo controle de um segmento (uma vez por segmento).

    python notebooks/01_create_control_group.py --segmento movel --data_disparo 2026-06-03
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import SparkSession

from notebooks._params import parametros
from src.segmentation import cria_controle, persiste_controle
from src.source import le_origem


def main(spark, segmento, data_disparo, origem, pasta_controle):
    fonte = le_origem(spark, origem)
    controle = cria_controle(fonte, segmento, data_disparo)
    situacao = persiste_controle(spark, controle, pasta_controle, segmento)
    n = controle.count()
    print(f"[{segmento}] controle {situacao}: {n} registros")
    return situacao


if __name__ == "__main__":
    p = parametros(segmento="movel", data_disparo="2026-06-03", origem="data/sample_mailing.csv", pasta_controle="saida/controle")
    spark = SparkSession.builder.master("local[2]").appName("controle").config("spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    main(spark, **p)
