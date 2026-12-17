# Dicionário de dados (sintéticos)

## `data/sample_mailing.csv`
| Coluna | Tipo | Descrição |
|---|---|---|
| segmento | string | `movel` ou `residencial` |
| telefone | string | Identificador sintético |
| contrato | string | Identificador sintético; um telefone pode ter vários |
| dbm | string | Terceiro componente da chave |
| data | date | Data de chegada do arquivo |
| os | string | Ordem de serviço (`OS01`, `OS02`...), nomes fictícios |
| nome_arquivo | string | Nome original, `MAILING_<OS>_<AAAAMMDD>.txt` |
| path | string | Caminho fictício |
| vencimento | string | Data fictícia |

## Controle persistido
As colunas da origem dos registros escolhidos, mais `data_inicio`.

## Saída de `02_process_mailing`
`saida/processamento/<segmento>/<dia>/arquivos/TESTEAB_*.txt`, `manifesto.json` (`arquivo`, `linhas`, `sha256`) e `livro_envios.csv`.

## `data/sample_dispatch_logs.csv`
| Coluna | Descrição |
|---|---|
| arquivo | Nome do arquivo enviado |
| sha256 | Hash do conteúdo |
| tentativa | Número da tentativa na execução |
| http_status | Resposta do cliente simulado |
| resultado | `ACEITO`, `FALHA_TRANSITORIA` ou `REJEITADO` |

O exemplo mostra um 503 seguido de aceite, um 400 rejeitado (sem repetição na mesma execução) e a reexecução: o aceito é pulado e o rejeitado é tentado de novo.
