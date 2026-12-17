# Arquitetura de Dados aplicada à Experimentação A/B

Pipeline de arquitetura de dados aplicado à experimentação A/B, utilizando Python, PySpark e Databricks. Contempla persistência de grupos experimentais, segmentação por chaves compostas, processamento de arquivos, integração entre sistemas, auditoria e validação de dados. Reprodução técnica com dados sintéticos.

![Python](https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-notebooks-FF3621)
![Testes](https://img.shields.io/badge/testes-52%20passando-2ea44f)
![Dados](https://img.shields.io/badge/dados-sint%C3%A9ticos-lightgrey)

## O problema

Um teste A/B em uma jornada de comunicação automática só vale se o grupo controle for **estável**: os mesmos clientes precisam ficar de fora do disparo em todos os dias do experimento. Os arquivos de mailing, porém, chegam todos os dias com composição diferente, e o disparo original enviava tudo.

Este projeto mostra o pipeline que transforma esse fluxo em um fluxo experimental: cria o controle uma única vez, persiste, remove esses clientes dos dias seguintes, gera um arquivo por grupo, envia e audita.

![Arquitetura antes e depois](docs/imagens/01-arquitetura-antes-depois.png)

## O que foi implementado no trabalho real e o que é evolução desta demonstração

Este repositório **não é o código de produção**. É uma reprodução técnica com dados fictícios. A tabela abaixo separa o que veio do trabalho real do que foi acrescentado depois, só para a demonstração.

| Tema | Trabalho real | Evolução técnica desta demonstração |
|---|---|---|
| Parametrização | Notebook parametrizado por data e segmento | Mantido |
| Unidade do experimento | Chave composta (telefone + contrato + DBM) por segmento | Mantida; segmento entra na chave |
| Seleção do controle | `sample(fraction=0.10, seed=42)`, ou seja, aproximadamente 10% | **Quantidade fixa**: `floor(10% × chaves)`, escolhidas por ordenação em hash determinístico |
| Persistência | Gravação do controle e bloqueio se já havia registro (`COUNT > 0`) | **Idempotente**: reexecutar com o mesmo resultado não faz nada; resultado diferente é recusado; trava contra execução simultânea |
| Chaves nulas | Não tratadas no desenho original | **Quarentena** (ou falha) das linhas com chave incompleta |
| Exclusão | `LEFT ANTI JOIN` por chave composta, por segmento | Mantida; a mesma chave com `left_semi` gera os removidos, e a soma é auditada |
| Arquivos | Um arquivo por `TESTE_AB` (`TESTEAB_` + nome original), campos de controle fora do arquivo | Mantido; acrescenta manifesto com SHA-256 e nunca sobrescreve |
| Envio | Disparo por HTTPS com tentativas | **Livro-razão** de tentativas e **prevenção de reenvio** do que já foi aceito |
| Auditoria | Notebook de auditoria e painel de acompanhamento | Reconciliação por multiconjunto (`exceptAll`), conferência de arquivos e do envio |
| Testes | Validação manual | **52 testes automatizados** em Spark local |

Detalhes em [`docs/original-vs-demonstrativo.md`](docs/original-vs-demonstrativo.md).

## Demonstrações visuais

### Exclusão por chave composta
![Exclusão por chave composta](docs/imagens/02-exclusao-chave-composta.png)

### Persistência do controle em três dias
![Persistência do controle](docs/imagens/03-persistencia-controle-3-dias.png)

### Reconciliação de volumetria
![Reconciliação](docs/imagens/04-reconciliacao-volumetria.png)

## Estrutura

```
notebooks/   01_create_control_group.py, 02_process_mailing.py, 03_audit_pipeline.py
src/         config, source, segmentation, file_export, dispatch, audit
data/        sample_mailing.csv, sample_dispatch_logs.csv (sintéticos)
scripts/     gera_dados_sinteticos.py, gera_logs_envio.py
tests/       test_control_group.py, test_segmentation.py, test_reconciliation.py
docs/        architecture.md, business_rules.md, data_dictionary.md, original-vs-demonstrativo.md
```

Esta organização é uma proposta para a reprodução, não a organização original.

## Como rodar

```bash
pip install -r requirements.txt            # PySpark 3.5 e pytest; requer Java 17 ou superior
python scripts/gera_dados_sinteticos.py    # opcional: regenera data/sample_mailing.csv

# dia inicial do segmento: cria e persiste o controle
python notebooks/01_create_control_group.py --segmento movel --data_disparo 2026-06-03
# dias seguintes: remove o controle, exporta e envia (simulado)
python notebooks/02_process_mailing.py --segmento movel --data_disparo 2026-06-04
# confere volumes, arquivos e envio
python notebooks/03_audit_pipeline.py --segmento movel --data_disparo 2026-06-04

pytest -q                                  # 52 testes, cerca de 1 minuto
```

Os notebooks são scripts Python com `main(spark, ...)`. No Databricks, os parâmetros vêm de widgets (`dbutils.widgets`); fora dele, de argumentos de linha de comando.

## Decisões técnicas

- **Quantidade fixa em vez de fração.** `sample(fraction=0.10)` devolve *aproximadamente* 10% e o valor varia com a semente. Aqui o controle tem `floor(n × 10%)` chaves. A regra de arredondar para baixo **precisa de aprovação** de quem responde pelo experimento.
- **Sorteio determinístico.** As chaves são ordenadas por `xxhash64(semente, chave)` e cortadas no tamanho alvo. O resultado não depende de particionamento, da ordem das linhas ou de duplicatas.
- **Persistência imutável.** O controle de um segmento é gravado uma vez. Uma segunda execução com o mesmo conteúdo é um no-op; com conteúdo diferente, é erro.
- **Reconciliação por multiconjunto.** Contagens iguais podem esconder um registro perdido e outro duplicado. `exceptAll` nos dois sentidos pega isso.
- **Exportação em uma passada.** Os arquivos são escritos com `toLocalIterator` ordenado, um por `TESTE_AB`, sem nunca sobrescrever.

## Limitações

- **Não foi executado no Databricks.** Os testes rodam em PySpark local. A execução em cluster, com Delta e armazenamento real, não foi validada.
- **Dados 100% sintéticos.** Datas, OS, segmentos e volumes são ilustrativos.
- **Envio simulado.** Não há chamada HTTPS real nem credenciais. O cliente simulado responde conforme um roteiro.
- **Exportação local.** Escrever o arquivo no driver não escala para volumes grandes. Em produção, a escrita deve ser feita pelo cluster, com atenção a arquivos de partes (`part-*`).
- **Fora do escopo:** calendário final de segmentos, chegada tardia de arquivos, arquivos com volume zero e concorrência entre execuções de segmentos diferentes.
- **Resultado do experimento.** Este projeto trata da entrega técnica e da operação do experimento. A análise estatística e o impacto financeiro não fazem parte do escopo e não são afirmados aqui.
- **Evoluções não implementadas no trabalho original** (idempotência, quantidade fixa, chaves nulas, prevenção de reenvio) são recomendações implementadas só nesta reprodução.

## Uso de IA

O código original foi desenvolvido com apoio de IA generativa. As regras de negócio, a arquitetura, a revisão e a validação foram conduzidas por mim. Esta reprodução também foi construída com apoio de IA, e o que ela afirma é verificado pelos testes e pelas execuções descritas acima.
