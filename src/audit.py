"""Auditoria: reconcilia origem, exclusão, arquivos e envio. Só lê; nunca altera dados."""
from __future__ import annotations

import csv
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.config import CHAVE, COLUNAS_FORA_DO_ARQUIVO, PERCENTUAL_CONTROLE
from src.dispatch import le_livro
from src.file_export import sha256_arquivo
from src.segmentation import quantidade_controle


class AuditoriaFalhou(AssertionError):
    pass


def reconcilia(elegivel: DataFrame, removidos: DataFrame, envio: DataFrame) -> dict:
    """origem = removidos + envio, comparando os REGISTROS (multiconjunto), não só as contagens.

    Duas contagens iguais podem esconder um registro perdido e outro duplicado; ``exceptAll`` não.
    """
    colunas = elegivel.columns
    reconstruido = removidos.select(*colunas).unionByName(envio.select(*colunas))
    perdidos = elegivel.exceptAll(reconstruido).count()
    excedentes = reconstruido.exceptAll(elegivel).count()
    origem, rem, env = elegivel.count(), removidos.count(), envio.count()
    if perdidos or excedentes or origem != rem + env:
        raise AuditoriaFalhou(f"Reconciliação falhou: perdidos={perdidos}, excedentes={excedentes}, origem={origem}, removidos={rem}, envio={env}")
    return {"origem": origem, "removidos": rem, "envio": env, "pct_removido": round(100 * rem / origem, 2) if origem else 0.0}


def controle_nao_vaza(envio: DataFrame, controle: DataFrame) -> None:
    vazou = envio.join(controle.select(*CHAVE).distinct(), CHAVE, "left_semi").count()
    if vazou:
        raise AuditoriaFalhou(f"{vazou} registro(s) do controle estão nos arquivos de envio.")


def pct_controle(controle: DataFrame, chaves_unicas_origem: int) -> dict:
    n = controle.select(*CHAVE).distinct().count()
    alvo = quantidade_controle(chaves_unicas_origem)
    return {"chaves_origem": chaves_unicas_origem, "chaves_controle": n, "alvo_floor": alvo,
            "pct_efetivo": round(100 * n / chaves_unicas_origem, 2) if chaves_unicas_origem else 0.0,
            "diverge_do_alvo": n != alvo}


def confere_arquivos(envio: DataFrame, manifesto: list[dict], pasta: str | Path) -> None:
    """Um arquivo por TESTE_AB, com as linhas certas, sem campos proibidos e com o hash do manifesto."""
    esperado = {r["TESTE_AB"]: r["n"] for r in envio.groupBy("TESTE_AB").agg(F.count("*").alias("n")).collect()}
    no_manifesto = {m["arquivo"]: m["linhas"] for m in manifesto}
    if no_manifesto != esperado:
        raise AuditoriaFalhou(f"Manifesto diverge da segmentação: {sorted(set(no_manifesto) ^ set(esperado))[:5]} / contagens")
    fisicos = sorted(p.name for p in Path(pasta).glob("*.txt"))
    if sorted(esperado) != fisicos:
        raise AuditoriaFalhou("Arquivos físicos diferem dos nomes esperados.")
    for m in manifesto:
        caminho = Path(pasta) / m["arquivo"]
        with caminho.open(newline="", encoding="utf-8") as f:
            leitor = csv.reader(f)
            cabecalho = next(leitor)
            if set(cabecalho) & set(COLUNAS_FORA_DO_ARQUIVO):
                raise AuditoriaFalhou(f"{m['arquivo']} contém coluna proibida.")
            if sum(1 for _ in leitor) != m["linhas"]:
                raise AuditoriaFalhou(f"{m['arquivo']}: número de linhas difere do manifesto.")
        if sha256_arquivo(caminho) != m["sha256"]:
            raise AuditoriaFalhou(f"{m['arquivo']}: hash difere do manifesto (arquivo alterado).")


def confere_envio(manifesto: list[dict], livro: str | Path) -> dict:
    """Arquivos sem envio aceito e falhas registradas. ACEITO != entregue ao usuário final."""
    registros = le_livro(livro)
    aceitos = {r["arquivo"] for r in registros if r["resultado"] == "ACEITO"}
    nomes = {m["arquivo"] for m in manifesto}
    return {"nao_enviados": sorted(nomes - aceitos), "desconhecidos_no_livro": sorted({r["arquivo"] for r in registros} - nomes),
            "tentativas_com_erro": sum(1 for r in registros if r["resultado"] != "ACEITO")}
