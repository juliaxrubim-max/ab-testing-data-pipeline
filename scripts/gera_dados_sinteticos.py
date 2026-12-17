"""Gera data/sample_mailing.csv: dados 100% fictícios e determinísticos.

Dois segmentos, quatro dias. Alguns telefones têm vários contratos, e alguns clientes do controle
reaparecem nos dias seguintes (para o grupo controle ter o que excluir). Nada é real.
"""
import csv
import random
from pathlib import Path

from src.config import COLUNAS_ORIGEM

DIAS = {"movel": ["2026-06-03", "2026-06-04", "2026-06-09", "2026-06-10"], "residencial": ["2026-06-09", "2026-06-10"]}
OS = {"movel": ("OS01", ["OS02", "OS03"]), "residencial": ("OS11", ["OS12", "OS13"])}
N_BASE = {"movel": 120, "residencial": 100}


def gera(semente: int = 7):
    rnd = random.Random(semente)
    linhas = []
    for seg, dias in DIAS.items():
        prefixo = "MV" if seg == "movel" else "RS"
        # universo de unidades: ~1,4 contratos por telefone
        unidades, tel = [], 0
        while len(unidades) < N_BASE[seg] * 2:
            tel += 1
            for k in range(rnd.choice([1, 1, 1, 2, 2, 3])):
                unidades.append((f"{prefixo}TEL{tel:04d}", f"{prefixo}C{len(unidades):05d}", f"{prefixo}D{len(unidades):05d}"))
        inicial, posteriores = OS[seg]
        base = unidades[: N_BASE[seg]]
        for i, dia in enumerate(dias):
            if dia == dias[0]:
                grupos = [(inicial, base)]
            else:   # clientes antigos reaparecem e entram clientes novos: a composição muda a cada dia
                grupos = []
                for j, os_ in enumerate(posteriores):
                    antigos = rnd.sample(base, 40)
                    novos = rnd.sample(unidades[N_BASE[seg]:], 30)
                    grupos.append((os_, antigos + novos))
            for os_, unidade in grupos:
                nome = f"MAILING_{os_}_{dia.replace('-', '')}.txt"
                for t, c, d in unidade:
                    linhas.append([seg, t, c, d, dia, os_, nome, f"/mailing/{nome}", "2026-06-20"])
        # duplicata legítima: o mesmo registro aparece duas vezes em um arquivo
        linhas.append(linhas[-1][:])
    return linhas


if __name__ == "__main__":
    destino = Path(__file__).resolve().parents[1] / "data" / "sample_mailing.csv"
    with destino.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(COLUNAS_ORIGEM)
        w.writerows(gera())
    print(destino, sum(1 for _ in destino.open()) - 1, "linhas")
