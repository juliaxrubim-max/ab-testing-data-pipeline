"""Notebook 2: filtra os arquivos elegíveis, exclui o controle, exporta e envia (simulado).

    python notebooks/02_process_mailing.py --segmento movel --data_disparo 2026-06-04
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import SparkSession

from notebooks._params import parametros
from src.config import PREFIXO_TESTE_AB
from src.dispatch import ClienteSimulado, envia_manifesto
from src.file_export import exporta_arquivos, grava_manifesto
from src.segmentation import adiciona_teste_ab, aplica_exclusao, aplica_politica_chaves, elegiveis, le_controle
from src.source import le_origem


def main(spark, segmento, data_disparo, origem, pasta_controle, pasta_saida, cliente=None):
    saida = Path(pasta_saida) / segmento / data_disparo
    if (saida / "manifesto.json").exists() or any((saida / "arquivos").glob("*.txt")):
        raise RuntimeError(f"{segmento} {data_disparo} já foi exportado; não é reprocessado.")
    fonte = le_origem(spark, origem)
    controle = le_controle(spark, pasta_controle, segmento)
    elegivel, quarentena = aplica_politica_chaves(elegiveis(fonte, segmento, data_disparo), "quarentena")
    removidos, envio = aplica_exclusao(elegivel, controle)
    envio = adiciona_teste_ab(envio, PREFIXO_TESTE_AB)
    manifesto = exporta_arquivos(envio, saida / "arquivos")
    grava_manifesto(manifesto, saida / "manifesto.json")
    resultados = envia_manifesto(manifesto, saida / "arquivos", cliente or ClienteSimulado(), saida / "livro_envios.csv")
    print(f"[{segmento} {data_disparo}] elegíveis={elegivel.count()} removidos={removidos.count()} envio={envio.count()} "
          f"arquivos={len(manifesto)} quarentena={quarentena.count()}")
    return elegivel, removidos, envio, controle, manifesto, resultados


if __name__ == "__main__":
    p = parametros(segmento="movel", data_disparo="2026-06-04", origem="data/sample_mailing.csv",
                   pasta_controle="saida/controle", pasta_saida="saida/processamento")
    spark = SparkSession.builder.master("local[2]").appName("processamento").config("spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    main(spark, **p)
