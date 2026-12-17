# Regras de negócio (valores fictícios)

1. **Unidade do experimento:** `segmento + telefone + contrato + dbm`. O telefone sozinho não basta: o mesmo telefone pode ter mais de um contrato.
2. **Segmentos têm datas de início diferentes.** Aqui: `movel` em 2026-06-03 e `residencial` em 2026-06-09. Antes do início, o processamento é recusado.
3. **Dia inicial do segmento:** só a OS inicial é tratada. Os 10% do controle são sorteados dela. Os outros 90% dessa OS seguem para envio pelo notebook 02.
4. **Dias seguintes:** só as OS posteriores são tratadas. Remove-se apenas quem está no controle do **mesmo segmento**.
5. **O controle é fixo.** Não há novo sorteio por dia. A porcentagem removida varia porque a composição dos arquivos varia.
6. **Quantidade do controle:** `floor(10% × chaves distintas)`. Menos de 10 chaves é erro (o controle teria 0). *Arredondar para baixo precisa de aprovação.*
7. **Chave incompleta** (nula ou vazia) vai para quarentena, não é enviada nem é usada para excluir, e a contagem aparece no relatório.
8. **Arquivos:** nome `TESTEAB_` + nome original; um arquivo físico por `TESTE_AB`; extensão `.txt` com conteúdo CSV; `PATH`, `NOME_ARQUIVO` e `TESTE_AB` ficam fora do conteúdo, mas permanecem na tabela.
9. **Envio:** só o que a auditoria aprovou. Um arquivo já aceito não é reenviado. `ACEITO` significa que o destino recebeu o arquivo, não que a mensagem foi entregue ao cliente.
10. **Reconciliação:** `origem = removidos + envio`, em contagem e em conteúdo.
