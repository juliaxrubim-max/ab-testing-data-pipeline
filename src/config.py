"""Parâmetros do experimento. Datas, OS e nomes são FICTÍCIOS (reprodução demonstrativa)."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date

# Unidade experimental: telefone + contrato + DBM (dentro de um segmento).
# O telefone sozinho NÃO identifica a unidade: um telefone pode ter vários contratos.
CHAVE = ["segmento", "telefone", "contrato", "dbm"]

PERCENTUAL_CONTROLE = 0.10
SEMENTE = 42
PREFIXO_TESTE_AB = "TESTEAB_"
# Campos que ficam na tabela de segmentação mas NÃO entram no conteúdo exportado.
COLUNAS_FORA_DO_ARQUIVO = ("path", "nome_arquivo", "TESTE_AB")
COLUNAS_ORIGEM = ["segmento", "telefone", "contrato", "dbm", "data", "os", "nome_arquivo", "path", "vencimento"]


class ConfigError(ValueError):
    """Parâmetro de execução inválido."""


@dataclass(frozen=True)
class Segmento:
    nome: str
    data_inicial: date
    os_inicial: str
    os_posteriores: tuple[str, ...]


SEGMENTOS = {
    "movel": Segmento("movel", date(2026, 6, 3), "OS01", ("OS02", "OS03")),
    "residencial": Segmento("residencial", date(2026, 6, 9), "OS11", ("OS12", "OS13")),
}


def segmento(nome: str) -> Segmento:
    """Valida o segmento ANTES de acessar a configuração (erro claro em vez de KeyError)."""
    if nome not in SEGMENTOS:
        raise ConfigError(f"Segmento inválido: {nome!r}. Use um de {sorted(SEGMENTOS)}.")
    return SEGMENTOS[nome]


def data_iso(texto: str) -> date:
    try:
        return date.fromisoformat(texto)
    except (TypeError, ValueError):
        raise ConfigError(f"Data inválida: {texto!r}. Use o formato AAAA-MM-DD.") from None
