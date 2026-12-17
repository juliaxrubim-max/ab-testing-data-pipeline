# Trabalho real × demonstração

| Item | Trabalho real | Esta demonstração |
|---|---|---|
| Ambiente | Notebooks no Databricks | PySpark local; scripts com `main(spark, ...)` |
| Código | Notebooks desenvolvidos com apoio de IA; regras, arquitetura, revisão e validação por mim | Reconstruído, modularizado e testado |
| Controle | `sample(fraction=0.10, seed=42)` | Quantidade fixa por hash determinístico |
| Persistência | Gravação + bloqueio por `COUNT > 0` + log + tentativas com append | Gravação imutável, comparação por impressão digital, trava de execução |
| Chave nula | Sem tratamento específico | Quarentena ou falha |
| Exclusão | `LEFT ANTI JOIN` por chave composta | Igual, mais `left_semi` para auditar o complemento |
| Arquivos | Um por `TESTE_AB` | Igual, mais manifesto e SHA-256 |
| Envio | HTTPS com tentativas | Simulado, com livro-razão e sem reenvio |
| Auditoria | Notebook e painel de acompanhamento complementar | Reconciliação por multiconjunto e conferências |
| Produtização | Feita pela engenharia, por falta de permissões na minha conta | Não se aplica |
| Prazo | Cerca de uma semana da descoberta à produção | Não se aplica |
| Resultado do experimento | Não acompanhei a análise estatística nem financeira | Fora do escopo |

## O que a demonstração não prova
- Que o código funciona no Databricks com dados reais.
- Qualquer efeito do experimento sobre resultados financeiros.
- Comportamento de chegada tardia, arquivos vazios ou execuções concorrentes entre segmentos.
