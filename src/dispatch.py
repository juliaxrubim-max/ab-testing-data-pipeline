"""Envio ao sistema de disparos (SIMULADO) com livro-razão: nada é reenviado.

Não há chamada de rede nem credencial. O cliente é injetado, então o mesmo código roda com um
cliente HTTP real em produção. Uma resposta de sucesso significa "aceito pelo destino", não
"entregue ao usuário final": o status final de entrega precisa ser conferido no sistema de disparos.
"""
from __future__ import annotations

import csv
import time
from pathlib import Path
from typing import Callable, Protocol

CAMPOS_LOG = ["arquivo", "sha256", "tentativa", "http_status", "resultado"]


class Cliente(Protocol):
    def envia(self, arquivo: Path) -> int:  # devolve o status HTTP
        ...


class ClienteSimulado:
    """Devolve respostas roteirizadas por arquivo (para demonstrar sucesso, falha transitória e rejeição)."""

    def __init__(self, roteiro: dict[str, list[int]] | None = None, padrao: int = 200):
        self.roteiro, self.padrao, self.chamadas = roteiro or {}, padrao, []

    def envia(self, arquivo: Path) -> int:
        self.chamadas.append(arquivo.name)
        fila = self.roteiro.get(arquivo.name)
        return fila.pop(0) if fila else self.padrao


def le_livro(caminho: str | Path) -> list[dict]:
    p = Path(caminho)
    if not p.exists():
        return []
    with p.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def _anexa(caminho: Path, registro: dict) -> None:
    novo = not caminho.exists()
    with caminho.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=CAMPOS_LOG)
        if novo:
            w.writeheader()
        w.writerow(registro)


def ja_aceitos(livro: list[dict]) -> set[tuple[str, str]]:
    return {(r["arquivo"], r["sha256"]) for r in livro if r["resultado"] == "ACEITO"}


def envia_manifesto(manifesto: list[dict], pasta: str | Path, cliente: Cliente, livro: str | Path,
                    max_tentativas: int = 3, espera: float = 0.0, dormir: Callable[[float], None] = time.sleep) -> list[dict]:
    """Envia cada arquivo do manifesto no máximo uma vez com sucesso.

    * arquivo já ACEITO no livro (mesmo nome e mesmo hash) é pulado: reexecutar não reenvia;
    * 5xx e 429 são transitórios: até ``max_tentativas``, com espera entre elas;
    * 4xx (exceto 429) é rejeição: não repete, o erro fica visível no resultado;
    * cada tentativa é registrada, inclusive as que falham.
    """
    livro = Path(livro)
    aceitos = ja_aceitos(le_livro(livro))
    resultados = []
    for m in manifesto:
        chave = (m["arquivo"], m["sha256"])
        if chave in aceitos:
            resultados.append({**m, "resultado": "PULADO_JA_ACEITO", "tentativas": 0})
            continue
        resultado, tentativa = "FALHA_TRANSITORIA", 0
        for tentativa in range(1, max_tentativas + 1):
            status = cliente.envia(Path(pasta) / m["arquivo"])
            if 200 <= status < 300:
                resultado = "ACEITO"
            elif status == 429 or status >= 500:
                resultado = "FALHA_TRANSITORIA"
            else:
                resultado = "REJEITADO"
            _anexa(livro, {"arquivo": m["arquivo"], "sha256": m["sha256"], "tentativa": tentativa,
                           "http_status": status, "resultado": resultado})
            if resultado != "FALHA_TRANSITORIA":
                break
            if tentativa < max_tentativas:
                dormir(espera * tentativa)
        resultados.append({**m, "resultado": resultado, "tentativas": tentativa})
    return resultados
