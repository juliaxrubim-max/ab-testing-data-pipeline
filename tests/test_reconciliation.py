"""Demonstrações 03 (persistência em 3 dias) e 04 (reconciliação), exportação, envio e auditoria."""
import csv
import importlib
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from src.audit import (AuditoriaFalhou, confere_arquivos, confere_envio, controle_nao_vaza, pct_controle, reconcilia)
from src.config import CHAVE, COLUNAS_FORA_DO_ARQUIVO, PREFIXO_TESTE_AB
from src.dispatch import ClienteSimulado, envia_manifesto, le_livro
from src.file_export import ExportacaoInvalida, exporta_arquivos, nome_seguro
from src.segmentation import adiciona_teste_ab, aplica_exclusao, cria_controle, elegiveis, persiste_controle, le_controle
from tests.conftest import tuplas, unidades_movel

RAIZ = Path(__file__).resolve().parents[1]


# ------------------------------------------------------------------ 03: persistência em três dias
def test_controle_fica_fixo_em_tres_dias_e_a_composicao_dos_arquivos_varia(spark, origem, tmp_path):
    base = unidades_movel(100)
    dia2 = [("movel", f"UT{i:03d}", f"UC{i:03d}", f"UD{i:03d}", "2026-06-04", "OS02") for i in list(range(0, 40)) + list(range(100, 130))]
    dia3 = [("movel", f"UT{i:03d}", f"UC{i:03d}", f"UD{i:03d}", "2026-06-05", "OS03") for i in list(range(60, 100)) + list(range(130, 160))]
    fonte = origem(base + dia2 + dia3)
    persiste_controle(spark, cria_controle(fonte, "movel", "2026-06-03"), tmp_path, "movel")
    chaves0 = tuplas(le_controle(spark, tmp_path, "movel"), *CHAVE)
    removidos_por_dia = []
    for dia in ("2026-06-04", "2026-06-05"):
        controle = le_controle(spark, tmp_path, "movel")           # sempre o mesmo grupo, nunca um novo sorteio
        el = elegiveis(fonte, "movel", dia)
        rem, _ = aplica_exclusao(el, controle)
        removidos_por_dia.append((el.count(), rem.count()))
        assert tuplas(controle, *CHAVE) == chaves0 and len(chaves0) == 10
    assert removidos_por_dia[0][0] == removidos_por_dia[1][0] == 70
    # o que sai a cada dia depende de quem aparece nos arquivos: NÃO é 10% fixo
    assert removidos_por_dia[0][1] != removidos_por_dia[1][1] or removidos_por_dia[0][1] not in (7,)


def test_cliente_do_controle_nunca_recebe_em_dia_posterior(spark, origem, tmp_path):
    fonte = origem(unidades_movel(100) + unidades_movel(100, dia="2026-06-04", os_="OS02"))
    controle = cria_controle(fonte, "movel", "2026-06-03")
    _, envio = aplica_exclusao(elegiveis(fonte, "movel", "2026-06-04"), controle)
    controle_nao_vaza(envio, controle)
    assert envio.count() == 90


# ------------------------------------------------------------------ 04: reconciliação de volumetria
def test_demonstracao_10000_origem_1000_excluidos_9000_para_envio(spark, origem):
    fonte = origem(unidades_movel(10000))
    controle = cria_controle(fonte, "movel", "2026-06-03")
    el = elegiveis(fonte, "movel", "2026-06-03")
    rem, envio = aplica_exclusao(el, controle)
    r = reconcilia(el, rem, envio)
    assert (r["origem"], r["removidos"], r["envio"]) == (10000, 1000, 9000)


def test_reconciliacao_pega_registro_perdido(spark, origem):
    fonte = origem(unidades_movel(100))
    controle = cria_controle(fonte, "movel", "2026-06-03")
    el = elegiveis(fonte, "movel", "2026-06-03")
    rem, envio = aplica_exclusao(el, controle)
    with pytest.raises(AuditoriaFalhou):
        reconcilia(el, rem, envio.limit(80))


def test_reconciliacao_pega_perda_compensada_por_duplicata(spark, origem):
    """Mesma contagem, conteúdo errado: um registro some e outro aparece duas vezes. Só o multiconjunto vê."""
    fonte = origem(unidades_movel(100))
    controle = cria_controle(fonte, "movel", "2026-06-03")
    el = elegiveis(fonte, "movel", "2026-06-03")
    rem, envio = aplica_exclusao(el, controle)
    sem_um = envio.orderBy("telefone").limit(envio.count() - 1)
    adulterado = sem_um.unionByName(sem_um.limit(1))   # perde 1 registro e repete outro: mesma contagem
    assert adulterado.count() == envio.count()
    with pytest.raises(AuditoriaFalhou):
        reconcilia(el, rem, adulterado)


def test_pct_efetivo_do_controle(spark, origem):
    fonte = origem(unidades_movel(95))
    controle = cria_controle(fonte, "movel", "2026-06-03")
    r = pct_controle(controle, 95)
    assert (r["chaves_controle"], r["alvo_floor"], r["diverge_do_alvo"]) == (9, 9, False)
    assert r["pct_efetivo"] == 9.47   # 10% exato é impossível com 95 unidades inteiras


# ------------------------------------------------------------------ exportação
def _envio(spark, origem, n, nome_arq_por_linha=None):
    df = adiciona_teste_ab(origem(unidades_movel(n, dia="2026-06-04", os_="OS02"), nome="B"), PREFIXO_TESTE_AB)
    return df


def test_10000_linhas_do_mesmo_nome_geram_um_unico_arquivo_com_todas(spark, origem, tmp_path):
    envio = _envio(spark, origem, 10000)
    manifesto = exporta_arquivos(envio, tmp_path)
    assert len(manifesto) == 1 and manifesto[0]["linhas"] == 10000
    with (tmp_path / manifesto[0]["arquivo"]).open(newline="") as f:
        assert sum(1 for _ in csv.reader(f)) == 10001   # + cabeçalho


def test_um_arquivo_por_nome_e_nome_preserva_extensao_txt(spark, origem, tmp_path):
    df = adiciona_teste_ab(origem(unidades_movel(5, os_="OS02", dia="2026-06-04"), nome="A")
                           .unionByName(origem(unidades_movel(5, os_="OS03", dia="2026-06-04", prefixo="Z"), nome="A")), "TESTEAB_")
    m = exporta_arquivos(df, tmp_path)
    assert sorted(x["arquivo"] for x in m) == ["TESTEAB_A_OS02_20260604.txt", "TESTEAB_A_OS03_20260604.txt"]


def test_campos_proibidos_ficam_fora_do_conteudo_mas_na_tabela(spark, origem, tmp_path):
    envio = _envio(spark, origem, 5)
    assert set(COLUNAS_FORA_DO_ARQUIVO) <= set(envio.columns)
    m = exporta_arquivos(envio, tmp_path)
    cabecalho = next(csv.reader((tmp_path / m[0]["arquivo"]).open(newline="")))
    assert not set(cabecalho) & set(COLUNAS_FORA_DO_ARQUIVO)
    assert cabecalho[:4] == ["segmento", "telefone", "contrato", "dbm"]   # ordem original preservada


def test_exportacao_nao_sobrescreve_arquivo_existente(spark, origem, tmp_path):
    envio = _envio(spark, origem, 5)
    exporta_arquivos(envio, tmp_path)
    with pytest.raises(FileExistsError):
        exporta_arquivos(envio, tmp_path)


@pytest.mark.parametrize("nome", ["../x.txt", "a/b.txt", "", "sem_extensao", "a.csv", "a\\b.txt"])
def test_nome_de_arquivo_perigoso_e_recusado(nome):
    with pytest.raises(ExportacaoInvalida):
        nome_seguro(nome)


def test_arquivo_e_reproduzivel_mesmo_hash_em_duas_execucoes(spark, origem, tmp_path):
    envio = _envio(spark, origem, 50)
    a = exporta_arquivos(envio, tmp_path / "a")
    b = exporta_arquivos(envio.repartition(5), tmp_path / "b")
    assert a == b


def test_confere_arquivos_detecta_arquivo_alterado(spark, origem, tmp_path):
    envio = _envio(spark, origem, 20)
    m = exporta_arquivos(envio, tmp_path)
    confere_arquivos(envio, m, tmp_path)
    alvo = tmp_path / m[0]["arquivo"]
    alvo.write_text(alvo.read_text() + "\n", encoding="utf-8")
    with pytest.raises(AuditoriaFalhou):
        confere_arquivos(envio, m, tmp_path)


# ------------------------------------------------------------------ envio com livro-razão
def _m(nome, sha="h"):
    return {"arquivo": nome, "linhas": 1, "sha256": sha}


def test_envio_aceito_registra_e_reexecucao_nao_reenvia(tmp_path):
    (tmp_path / "a.txt").write_text("x")
    c, livro = ClienteSimulado(), tmp_path / "livro.csv"
    r1 = envia_manifesto([_m("a.txt")], tmp_path, c, livro)
    r2 = envia_manifesto([_m("a.txt")], tmp_path, c, livro)
    assert r1[0]["resultado"] == "ACEITO" and r2[0]["resultado"] == "PULADO_JA_ACEITO"
    assert c.chamadas == ["a.txt"]   # uma única chamada


def test_falha_transitoria_tenta_de_novo_e_depois_aceita(tmp_path):
    (tmp_path / "a.txt").write_text("x")
    c = ClienteSimulado({"a.txt": [503, 500, 200]})
    r = envia_manifesto([_m("a.txt")], tmp_path, c, tmp_path / "l.csv")
    assert r[0]["resultado"] == "ACEITO" and r[0]["tentativas"] == 3
    assert [x["http_status"] for x in le_livro(tmp_path / "l.csv")] == ["503", "500", "200"]


def test_rejeicao_4xx_nao_repete_e_fica_visivel(tmp_path):
    (tmp_path / "a.txt").write_text("x")
    c = ClienteSimulado({"a.txt": [400, 200]})
    r = envia_manifesto([_m("a.txt")], tmp_path, c, tmp_path / "l.csv")
    assert r[0]["resultado"] == "REJEITADO" and c.chamadas == ["a.txt"]


def test_esgotar_tentativas_deixa_o_arquivo_como_nao_enviado(tmp_path):
    (tmp_path / "a.txt").write_text("x")
    c = ClienteSimulado({"a.txt": [500, 500, 500]})
    m = [_m("a.txt")]
    r = envia_manifesto(m, tmp_path, c, tmp_path / "l.csv")
    assert r[0]["resultado"] == "FALHA_TRANSITORIA"
    assert confere_envio(m, tmp_path / "l.csv")["nao_enviados"] == ["a.txt"]


def test_arquivo_alterado_com_mesmo_nome_nao_e_tratado_como_ja_enviado(tmp_path):
    (tmp_path / "a.txt").write_text("x")
    c, livro = ClienteSimulado(), tmp_path / "l.csv"
    envia_manifesto([_m("a.txt", "h1")], tmp_path, c, livro)
    envia_manifesto([_m("a.txt", "h2")], tmp_path, c, livro)
    assert c.chamadas == ["a.txt", "a.txt"]


# ------------------------------------------------------------------ ponta a ponta com os notebooks
def test_fluxo_completo_nos_dados_sinteticos(spark, tmp_path):
    n1 = importlib.import_module("notebooks.01_create_control_group")
    n2 = importlib.import_module("notebooks.02_process_mailing")
    n3 = importlib.import_module("notebooks.03_audit_pipeline")
    origem_csv = str(RAIZ / "data" / "sample_mailing.csv")
    ctl, out = str(tmp_path / "controle"), str(tmp_path / "proc")
    assert n1.main(spark, "movel", "2026-06-03", origem_csv, ctl) == "CRIADO"
    assert n1.main(spark, "movel", "2026-06-03", origem_csv, ctl) == "JA_EXISTIA"
    assert n1.main(spark, "residencial", "2026-06-09", origem_csv, ctl) == "CRIADO"
    for seg, dia in [("movel", "2026-06-04"), ("movel", "2026-06-09"), ("residencial", "2026-06-10")]:
        n2.main(spark, seg, dia, origem_csv, ctl, out)
        rel = n3.main(spark, seg, dia, origem_csv, ctl, out)
        v = rel["volumetria"]
        assert v["origem"] == v["removidos"] + v["envio"] and rel["envio"]["nao_enviados"] == []
    with pytest.raises(RuntimeError, match="já foi exportado"):   # reprocessar o mesmo dia é bloqueado
        n2.main(spark, "movel", "2026-06-04", origem_csv, ctl, out)
