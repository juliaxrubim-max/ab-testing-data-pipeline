"""Demonstração 02 (chave composta) e regras de exclusão por segmento e por dia."""
import pytest

from src.config import CHAVE, ConfigError
from src.segmentation import (adiciona_teste_ab, aplica_exclusao, aplica_politica_chaves, cria_controle, elegiveis,
                              exclusao_somente_telefone, separa_chaves_incompletas, ControleInvalido)
from tests.conftest import tuplas, unidades_movel


def _controle(spark, origem, linhas):
    return origem(linhas)  # as colunas de chave bastam para a exclusão


def test_demonstracao_exclusao_por_telefone_x_chave_composta(spark, origem):
    """O exemplo exato da demonstração: TEL01 tem dois contratos, só um deles é controle."""
    d = "2026-06-04"
    dia = origem([("movel", "TEL01", "C001", "D01", d, "OS02"), ("movel", "TEL01", "C002", "D02", d, "OS02"),
                  ("movel", "TEL02", "C003", "D03", d, "OS02")])
    controle = origem([("movel", "TEL01", "C001", "D01", "2026-06-03", "OS01")])
    erra = tuplas(exclusao_somente_telefone(dia, controle), "telefone", "contrato")
    _, envio = aplica_exclusao(dia, controle)
    assert erra == [("TEL02", "C003")]                                        # removeu TEL01/C002 indevidamente
    assert tuplas(envio, "telefone", "contrato") == [("TEL01", "C002"), ("TEL02", "C003")]  # preservou


def test_mesmo_telefone_e_contrato_com_dbm_diferente_nao_e_excluido(spark, origem):
    dia = origem([("movel", "T", "C", "D1", "2026-06-04", "OS02"), ("movel", "T", "C", "D2", "2026-06-04", "OS02")])
    controle = origem([("movel", "T", "C", "D1", "2026-06-03", "OS01")])
    removidos, envio = aplica_exclusao(dia, controle)
    assert tuplas(removidos, "dbm") == [("D1",)] and tuplas(envio, "dbm") == [("D2",)]


def test_controle_de_um_segmento_nao_exclui_o_outro(spark, origem):
    controle = origem([("movel", "T", "C", "D", "2026-06-03", "OS01")])
    residencial = origem([("residencial", "T", "C", "D", "2026-06-10", "OS12")])
    removidos, envio = aplica_exclusao(residencial, controle)
    assert removidos.count() == 0 and envio.count() == 1


def test_exclusao_preserva_duplicatas_legitimas(spark, origem):
    linha = ("movel", "T", "C", "D", "2026-06-04", "OS02")
    dia = origem([linha, linha, ("movel", "T2", "C2", "D2", "2026-06-04", "OS02")])
    controle = origem([("movel", "T2", "C2", "D2", "2026-06-03", "OS01")])
    _, envio = aplica_exclusao(dia, controle)
    assert envio.count() == 2  # as duas cópias do mesmo registro seguem para envio


# ------------------------------------------------------------------ elegibilidade por dia e OS
def test_dia_inicial_trata_so_a_os_inicial(spark, origem):
    base = origem(unidades_movel(5) + unidades_movel(5, os_="OS02", prefixo="Z"))
    assert [r.os for r in elegiveis(base, "movel", "2026-06-03").select("os").distinct().collect()] == ["OS01"]


def test_dias_seguintes_tratam_so_as_os_posteriores(spark, origem):
    base = origem(unidades_movel(5, dia="2026-06-04") + unidades_movel(5, dia="2026-06-04", os_="OS02", prefixo="Z")
                  + unidades_movel(5, dia="2026-06-04", os_="OS99", prefixo="Y"))
    assert {r.os for r in elegiveis(base, "movel", "2026-06-04").select("os").collect()} == {"OS02"}


def test_antes_do_inicio_do_experimento_e_erro(spark, origem):
    with pytest.raises(ConfigError, match="anterior ao início"):
        elegiveis(origem(unidades_movel(3, dia="2026-06-02")), "movel", "2026-06-02")


def test_movel_continua_tratado_no_dia_inicial_do_residencial(spark, origem):
    """09/06: Residencial inicia (OS11) e Móvel, que já está ativo, segue com as OS posteriores."""
    base = origem(unidades_movel(3, dia="2026-06-09", os_="OS02") + [("residencial", "R1", "RC1", "RD1", "2026-06-09", "OS11")])
    assert elegiveis(base, "movel", "2026-06-09").count() == 3
    assert elegiveis(base, "residencial", "2026-06-09").count() == 1


# ------------------------------------------------------------------ chaves nulas
def test_chave_incompleta_vai_para_quarentena_e_nao_e_enviada_nem_excluida(spark, origem):
    dia = origem([("movel", "T", "C", "D", "2026-06-04", "OS02"), ("movel", None, "C", "D", "2026-06-04", "OS02"),
                  ("movel", "T", "  ", "D", "2026-06-04", "OS02")])
    validos, quarentena = aplica_politica_chaves(dia, "quarentena")
    assert validos.count() == 1 and quarentena.count() == 2


def test_politica_falhar_interrompe(spark, origem):
    dia = origem([("movel", None, "C", "D", "2026-06-04", "OS02")])
    with pytest.raises(ControleInvalido):
        aplica_politica_chaves(dia, "falhar")


def test_join_comum_nao_casa_null_com_null(spark, origem):
    """Por que é preciso tratar: a linha com chave nula nunca seria excluída por um join comum."""
    controle = origem([("movel", None, "C", "D", "2026-06-03", "OS01")])
    dia = origem([("movel", None, "C", "D", "2026-06-04", "OS02")])
    _, envio = aplica_exclusao(dia, controle)
    assert envio.count() == 1


def test_teste_ab_prefixa_o_nome_do_arquivo(spark, origem):
    df = adiciona_teste_ab(origem([("movel", "T", "C", "D", "2026-06-04", "OS02")], nome="X"), "TESTEAB_")
    assert df.first().TESTE_AB == "TESTEAB_X_OS02_20260604.txt"
