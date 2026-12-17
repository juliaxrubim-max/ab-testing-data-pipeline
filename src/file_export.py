"""Exportação: um arquivo físico por valor distinto de TESTE_AB, com manifesto."""
from __future__ import annotations

import csv
import hashlib
import json
from pathlib import Path

from pyspark.sql import DataFrame

from src.config import COLUNAS_FORA_DO_ARQUIVO, CHAVE


class ExportacaoInvalida(RuntimeError):
    pass


def nome_seguro(nome: str) -> str:
    """O nome do arquivo vem dos dados: impede caminho (../), vazio e extensão inesperada."""
    if not nome or Path(nome).name != nome or "\\" in nome or not nome.endswith(".txt"):
        raise ExportacaoInvalida(f"Nome de arquivo inválido: {nome!r}")
    return nome


def sha256_arquivo(caminho: Path) -> str:
    return hashlib.sha256(caminho.read_bytes()).hexdigest()


def exporta_arquivos(envio: DataFrame, pasta: str | Path) -> list[dict]:
    """Escreve os arquivos e devolve o manifesto [{arquivo, linhas, sha256}].

    * cada TESTE_AB distinto gera exatamente UM arquivo, com TODAS as suas linhas (sem agregar nem deduplicar);
    * PATH, NOME_ARQUIVO e TESTE_AB ficam fora do conteúdo (mas continuam na tabela);
    * ordem das colunas preservada; linhas ordenadas por chave, para o arquivo ser reproduzível;
    * modo ``x``: nunca sobrescreve um arquivo existente (reexecução não reenvia nem altera nada).

    Escolha demonstrativa: percorre o resultado uma vez, em ordem, com ``toLocalIterator`` (memória
    constante no driver). Para volumes grandes, o caminho certo é escrever em paralelo por arquivo
    no armazenamento distribuído e renomear o part-file, o que não é feito aqui.
    """
    pasta = Path(pasta)
    pasta.mkdir(parents=True, exist_ok=True)
    colunas = [c for c in envio.columns if c not in COLUNAS_FORA_DO_ARQUIVO]
    ordenado = envio.select("TESTE_AB", *colunas).orderBy("TESTE_AB", *CHAVE, *[c for c in colunas if c not in CHAVE])
    manifesto: list[dict] = []
    atual, handle, writer, n = None, None, None, 0

    def fecha():
        if handle:
            handle.close()
            manifesto.append({"arquivo": atual, "linhas": n, "sha256": sha256_arquivo(pasta / atual)})

    try:
        for linha in ordenado.toLocalIterator():
            if linha["TESTE_AB"] != atual:
                fecha()
                atual = nome_seguro(linha["TESTE_AB"])
                handle = (pasta / atual).open("x", newline="", encoding="utf-8")
                writer = csv.writer(handle)
                writer.writerow(colunas)
                n = 0
            writer.writerow(["" if linha[c] is None else linha[c] for c in colunas])
            n += 1
        fecha()
    finally:
        if handle and not handle.closed:
            handle.close()
    return manifesto


def grava_manifesto(manifesto: list[dict], caminho: str | Path) -> None:
    Path(caminho).write_text(json.dumps(manifesto, ensure_ascii=False, indent=2), encoding="utf-8")
