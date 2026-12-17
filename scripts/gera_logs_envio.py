"""Gera data/sample_dispatch_logs.csv: uma execução roteirizada do envio simulado.

Mostra no livro-razão uma falha transitória (503, depois aceito), uma rejeição (400, sem repetição)
e a reexecução do mesmo manifesto, que não reenvia o que já foi aceito. Tudo sintético.
"""
import shutil
import sys
import tempfile
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ))

from pyspark.sql import SparkSession  # noqa: E402

from src.dispatch import ClienteSimulado, envia_manifesto  # noqa: E402
import importlib  # noqa: E402

n1 = importlib.import_module("notebooks.01_create_control_group")
n2 = importlib.import_module("notebooks.02_process_mailing")


def main():
    spark = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false") \
        .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    tmp = Path(tempfile.mkdtemp())
    origem = str(RAIZ / "data" / "sample_mailing.csv")
    n1.main(spark, "movel", "2026-06-03", origem, str(tmp / "ctl"))
    roteiro = {"TESTEAB_MAILING_OS02_20260604.txt": [503, 200], "TESTEAB_MAILING_OS03_20260604.txt": [400]}
    n2.main(spark, "movel", "2026-06-04", origem, str(tmp / "ctl"), str(tmp / "out"), cliente=ClienteSimulado(roteiro))
    base = tmp / "out" / "movel" / "2026-06-04"
    import json
    manifesto = json.loads((base / "manifesto.json").read_text())
    envia_manifesto(manifesto, base / "arquivos", ClienteSimulado(), base / "livro_envios.csv")   # reexecução
    shutil.copy(base / "livro_envios.csv", RAIZ / "data" / "sample_dispatch_logs.csv")
    shutil.rmtree(tmp)
    spark.stop()


if __name__ == "__main__":
    main()
