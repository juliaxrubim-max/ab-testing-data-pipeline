"""Controle fixo e exclusão por chave composta (módulo central do projeto)."""
from __future__ import annotations

import os
from contextlib import contextmanager
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import CHAVE, PERCENTUAL_CONTROLE, SEMENTE, ConfigError, data_iso, segmento as cfg_segmento


class ControleInvalido(RuntimeError):
    """O controle não pode ser criado ou difere do já persistido."""


# ---------------------------------------------------------------- chaves incompletas
def condicao_chave_incompleta() -> "F.Column":
    cond = F.lit(False)
    for c in CHAVE:
        cond = cond | F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == "")
    return cond


def separa_chaves_incompletas(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Devolve (registros com chave completa, registros em quarentena).

    Um join comum do Spark não casa NULL com NULL: um registro com chave incompleta
    nunca seria excluído, mesmo que "devesse" ser. Em vez de decidir em silêncio,
    o pipeline separa esses registros e deixa a política explícita (ver ``politica``).
    """
    marcado = df.withColumn("_incompleta", condicao_chave_incompleta())
    return (marcado.filter(~F.col("_incompleta")).drop("_incompleta"),
            marcado.filter(F.col("_incompleta")).drop("_incompleta"))


def aplica_politica_chaves(df: DataFrame, politica: str) -> tuple[DataFrame, DataFrame]:
    validos, quarentena = separa_chaves_incompletas(df)
    if politica == "falhar" and quarentena.limit(1).count():
        raise ControleInvalido("Há registros com chave incompleta na origem; revise antes de prosseguir.")
    if politica not in ("falhar", "quarentena"):
        raise ConfigError("politica deve ser 'falhar' ou 'quarentena'")
    return validos, quarentena


# ---------------------------------------------------------------- elegibilidade
def elegiveis(origem: DataFrame, nome_segmento: str, dia: str) -> DataFrame:
    """Registros do dia que o experimento deve tratar naquele segmento.

    * no dia inicial: SÓ a OS inicial (as demais não são tocadas pela inicialização);
    * nos dias seguintes: somente as OS posteriores;
    * antes do início: erro.
    """
    cfg, d = cfg_segmento(nome_segmento), data_iso(dia)
    if d < cfg.data_inicial:
        raise ConfigError(f"{dia} é anterior ao início do experimento em {nome_segmento} ({cfg.data_inicial}).")
    oss = [cfg.os_inicial] if d == cfg.data_inicial else list(cfg.os_posteriores)
    return origem.filter((F.col("segmento") == nome_segmento) & (F.col("data") == F.lit(dia).cast("date"))
                         & (F.col("os").cast("string").isin(oss)))


# ---------------------------------------------------------------- criação do controle
def quantidade_controle(n_chaves: int, percentual: float = PERCENTUAL_CONTROLE) -> int:
    """floor(n x percentual). Com n não divisível por 10, 10% exato é impossível com unidades inteiras;
    o arredondamento para baixo é a regra DEMONSTRATIVA e precisa ser aprovada em produção."""
    return int(n_chaves * percentual + 1e-9)


def seleciona_controle(chaves: DataFrame, percentual: float = PERCENTUAL_CONTROLE, semente: int = SEMENTE) -> DataFrame:
    """Seleciona uma QUANTIDADE FIXA de chaves, de forma determinística.

    Ordena por hash(semente, chave) e corta no ``limit``. Diferente de ``sample(fraction=...)``,
    que devolve ~10% (varia) e muda com o particionamento, o resultado aqui depende só dos dados.
    """
    n = chaves.count()
    k = quantidade_controle(n, percentual)
    if k < 1:
        raise ControleInvalido(f"População insuficiente ({n} chaves) para o percentual {percentual:.0%}.")
    return chaves.orderBy(F.xxhash64(F.lit(semente), *CHAVE), *CHAVE).limit(k)


def cria_controle(origem: DataFrame, nome_segmento: str, dia: str, percentual: float = PERCENTUAL_CONTROLE) -> DataFrame:
    """Controle do segmento: registros COMPLETOS das chaves sorteadas na OS inicial do dia inicial."""
    cfg = cfg_segmento(nome_segmento)
    if data_iso(dia) != cfg.data_inicial:
        raise ControleInvalido(f"O controle só pode ser criado em {cfg.data_inicial} ({nome_segmento}); recebido {dia}.")
    base = elegiveis(origem, nome_segmento, dia)
    if base.limit(1).count() == 0:
        raise ControleInvalido("Nenhum registro na origem para o dia inicial; confira se a carga chegou completa.")
    validos, _ = aplica_politica_chaves(base, "falhar")   # antes de congelar o grupo, nada pode ficar ambíguo
    chaves = validos.select(*CHAVE).distinct()
    escolhidas = seleciona_controle(chaves, percentual)
    return validos.join(escolhidas, CHAVE, "left_semi").withColumn("data_inicio", F.lit(dia).cast("date"))


# ---------------------------------------------------------------- persistência idempotente
@contextmanager
def trava_segmento(pasta: str | Path, nome_segmento: str):
    """Impede duas criações simultâneas do mesmo controle (arquivo de trava exclusivo).

    Demonstração local. Em produção, o equivalente é uma execução serial por segmento no orquestrador
    ou uma transação na tabela de destino.
    """
    pasta = Path(pasta)
    pasta.mkdir(parents=True, exist_ok=True)
    caminho = pasta / f"{nome_segmento}.lock"
    try:
        fd = os.open(caminho, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        raise ControleInvalido(f"Já existe uma execução em andamento para {nome_segmento}.") from None
    try:
        yield
    finally:
        os.close(fd)
        caminho.unlink(missing_ok=True)


def impressao_digital(controle: DataFrame) -> tuple[int, int]:
    """(quantidade, soma de hashes das chaves): independente da ordem das linhas."""
    r = controle.select(*CHAVE).distinct().agg(F.count("*").alias("n"), F.sum(F.xxhash64(*CHAVE)).alias("h")).first()
    return int(r["n"]), int(r["h"] or 0)


def persiste_controle(spark: SparkSession, controle: DataFrame, pasta: str | Path, nome_segmento: str) -> str:
    """Grava o controle uma única vez. Devolve 'CRIADO' ou 'JA_EXISTIA'.

    Reexecutar com o MESMO conteúdo é um no-op; com conteúdo diferente, erro. Nunca faz append cego:
    uma retentativa depois de uma escrita parcial não duplica registros.
    """
    destino = Path(pasta) / f"segmento={nome_segmento}"
    with trava_segmento(pasta, nome_segmento):
        if destino.exists():
            existente = spark.read.parquet(str(destino))
            if impressao_digital(existente) != impressao_digital(controle):
                raise ControleInvalido("O controle persistido é diferente do recalculado; o grupo é imutável.")
            return "JA_EXISTIA"
        controle.write.mode("errorifexists").parquet(str(destino))
        return "CRIADO"


def le_controle(spark: SparkSession, pasta: str | Path, nome_segmento: str) -> DataFrame:
    destino = Path(pasta) / f"segmento={nome_segmento}"
    if not destino.exists():
        raise ControleInvalido(f"Controle de {nome_segmento} ainda não foi criado.")
    return spark.read.parquet(str(destino))


# ---------------------------------------------------------------- exclusão seletiva
def aplica_exclusao(elegivel: DataFrame, controle: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(removidos, para_envio): exclui só as combinações exatas do controle do MESMO segmento.

    ``left_semi`` = quem está no controle; ``left_anti`` = quem segue para disparo. Os dois são
    complementares por construção, e preservam duplicatas legítimas (não há deduplicação).
    """
    chaves = controle.select(*CHAVE).distinct()
    removidos = elegivel.join(chaves, CHAVE, "left_semi")
    envio = elegivel.join(chaves, CHAVE, "left_anti")
    return removidos, envio


def exclusao_somente_telefone(elegivel: DataFrame, controle: DataFrame) -> DataFrame:
    """O ERRO que a chave composta evita (ACRESCENTADO NA DEMO, só para demonstrar)."""
    telefones = controle.select("segmento", "telefone").distinct()
    return elegivel.join(telefones, ["segmento", "telefone"], "left_anti")


def adiciona_teste_ab(df: DataFrame, prefixo: str) -> DataFrame:
    return df.withColumn("TESTE_AB", F.concat(F.lit(prefixo), F.col("nome_arquivo")))
