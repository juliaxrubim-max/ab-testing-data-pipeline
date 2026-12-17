"""Notebook 3: auditoria somente leitura de um segmento e dia já processados.

    python notebooks/03_audit_pipeline.py --segmento movel --data_disparo 2026-06-04
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import SparkSession

from notebooks._params import parametros
from src.audit import confere_arquivos, confere_envio, controle_nao_vaza, pct_controle, reconcilia
from src.config import PREFIXO_TESTE_AB
from src.segmentation import adiciona_teste_ab, aplica_exclusao, aplica_politica_chaves, elegiveis, le_controle
from src.source import le_origem


def main(spark, segmento, data_disparo, origem, pasta_controle, pasta_saida):
    saida = Path(pasta_saida) / segmento / data_disparo
    fonte = le_origem(spark, origem)
    controle = le_controle(spark, pasta_controle, segmento)
    elegivel, _ = aplica_politica_chaves(elegiveis(fonte, segmento, data_disparo), "quarentena")
    removidos, envio = aplica_exclusao(elegivel, controle)
    envio = adiciona_teste_ab(envio, PREFIXO_TESTE_AB)
    manifesto = json.loads((saida / "manifesto.json").read_text(encoding="utf-8"))
    relatorio = {"volumetria": reconcilia(elegivel, removidos, envio)}
    controle_nao_vaza(envio, controle)
    confere_arquivos(envio, manifesto, saida / "arquivos")
    relatorio["envio"] = confere_envio(manifesto, saida / "livro_envios.csv")
    print(json.dumps(relatorio, ensure_ascii=False, indent=2))
    return relatorio


if __name__ == "__main__":
    p = parametros(segmento="movel", data_disparo="2026-06-04", origem="data/sample_mailing.csv",
                   pasta_controle="saida/controle", pasta_saida="saida/processamento")
    spark = SparkSession.builder.master("local[2]").appName("auditoria").config("spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    main(spark, **p)
