"""Criação, quantidade, determinismo e persistência idempotente do grupo controle."""
import pytest

from src.config import CHAVE, ConfigError
from src.segmentation import (ControleInvalido, cria_controle, impressao_digital, le_controle, persiste_controle,
                              quantidade_controle, seleciona_controle, trava_segmento)
from tests.conftest import tuplas, unidades_movel


def test_quantidade_fixa_floor():
    assert [quantidade_controle(n) for n in (10, 19, 20, 99, 100, 1234)] == [1, 1, 2, 9, 10, 123]


def test_controle_tem_exatamente_floor_de_10_por_cento(spark, origem):
    c = cria_controle(origem(unidades_movel(100)), "movel", "2026-06-03")
    assert c.select(*CHAVE).distinct().count() == 10


def test_amostragem_aproximada_nao_garante_o_que_a_quantidade_fixa_garante(spark, origem):
    """Por que sample(fraction) foi trocado: ele devolve ~10%, e o valor muda com a semente."""
    chaves = origem(unidades_movel(1000)).select(*CHAVE).distinct()
    contagens = {chaves.sample(fraction=0.10, seed=s).count() for s in range(5)}
    assert len(contagens) > 1 and contagens != {100}
    assert seleciona_controle(chaves).count() == 100


def test_selecao_e_deterministica_e_nao_depende_do_particionamento(spark, origem):
    base = origem(unidades_movel(200))
    a = tuplas(cria_controle(base, "movel", "2026-06-03"), *CHAVE)
    b = tuplas(cria_controle(base.repartition(7).orderBy("telefone", ascending=False), "movel", "2026-06-03"), *CHAVE)
    assert a == b


def test_duplicatas_na_origem_nao_mudam_o_sorteio(spark, origem):
    linhas = unidades_movel(100)
    a = cria_controle(origem(linhas), "movel", "2026-06-03")
    b = cria_controle(origem(linhas + linhas[:30]), "movel", "2026-06-03")
    assert tuplas(a, *CHAVE) == sorted(set(tuplas(b, *CHAVE)))


def test_controle_guarda_os_registros_completos_das_chaves(spark, origem):
    c = cria_controle(origem(unidades_movel(20)), "movel", "2026-06-03")
    assert {"os", "nome_arquivo", "path", "vencimento", "data_inicio"} <= set(c.columns)


def test_populacao_menor_que_10_chaves_e_erro(spark, origem):
    with pytest.raises(ControleInvalido, match="insuficiente"):
        cria_controle(origem(unidades_movel(9)), "movel", "2026-06-03")


def test_chave_nula_bloqueia_a_criacao_do_controle(spark, origem):
    linhas = unidades_movel(30) + [("movel", None, "X", "Y", "2026-06-03", "OS01")]
    with pytest.raises(ControleInvalido, match="incompleta"):
        cria_controle(origem(linhas), "movel", "2026-06-03")


def test_so_cria_no_dia_inicial_do_segmento(spark, origem):
    with pytest.raises(ControleInvalido, match="só pode ser criado"):
        cria_controle(origem(unidades_movel(50, dia="2026-06-04")), "movel", "2026-06-04")


def test_so_a_os_inicial_entra_no_controle(spark, origem):
    linhas = unidades_movel(50) + unidades_movel(50, os_="OS02", prefixo="Z")
    c = cria_controle(origem(linhas), "movel", "2026-06-03")
    assert [r.os for r in c.select("os").distinct().collect()] == ["OS01"]


def test_segmento_e_data_invalidos_dao_erro_claro(spark, origem):
    with pytest.raises(ConfigError, match="Segmento inválido"):
        cria_controle(origem(unidades_movel(20)), "corporativo", "2026-06-03")
    with pytest.raises(ConfigError, match="Data inválida"):
        cria_controle(origem(unidades_movel(20)), "movel", "03/06/2026")


# ------------------------------------------------------------------ persistência idempotente
def test_reexecutar_nao_muda_nem_duplica_o_controle(spark, origem, tmp_path):
    base = origem(unidades_movel(100))
    c = cria_controle(base, "movel", "2026-06-03")
    assert persiste_controle(spark, c, tmp_path, "movel") == "CRIADO"
    antes = tuplas(le_controle(spark, tmp_path, "movel"), *CHAVE)
    assert persiste_controle(spark, cria_controle(base, "movel", "2026-06-03"), tmp_path, "movel") == "JA_EXISTIA"
    assert tuplas(le_controle(spark, tmp_path, "movel"), *CHAVE) == antes and len(antes) == 10


def test_controle_diferente_do_persistido_e_recusado(spark, origem, tmp_path):
    persiste_controle(spark, cria_controle(origem(unidades_movel(100)), "movel", "2026-06-03"), tmp_path, "movel")
    outro = cria_controle(origem(unidades_movel(100, prefixo="Q")), "movel", "2026-06-03")
    with pytest.raises(ControleInvalido, match="imutável"):
        persiste_controle(spark, outro, tmp_path, "movel")


def test_execucao_simultanea_do_mesmo_segmento_e_bloqueada(tmp_path):
    with trava_segmento(tmp_path, "movel"):
        with pytest.raises(ControleInvalido, match="em andamento"):
            with trava_segmento(tmp_path, "movel"):
                pass
    with trava_segmento(tmp_path, "movel"):  # liberada ao fim
        pass


def test_ler_controle_inexistente_e_erro(spark, tmp_path):
    with pytest.raises(ControleInvalido, match="ainda não foi criado"):
        le_controle(spark, tmp_path, "residencial")


def test_impressao_digital_independe_da_ordem(spark, origem):
    c = cria_controle(origem(unidades_movel(100)), "movel", "2026-06-03")
    assert impressao_digital(c) == impressao_digital(c.orderBy("telefone", ascending=False))
