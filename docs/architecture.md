# Arquitetura

```mermaid
flowchart LR
    A[Arquivos de mailing] --> T[(Tabela de mailing)]
    T --> E{Elegíveis<br/>segmento + dia + OS}
    E --> Q[Quarentena<br/>chave incompleta]
    E --> X[Exclusão por chave composta]
    C[(Controle persistido<br/>por segmento)] --> X
    X -->|left_semi| R[Removidos]
    X -->|left_anti| S[Para envio]
    S --> F[1 arquivo por TESTE_AB<br/>+ manifesto SHA-256]
    F --> D[Envio com livro-razão]
    R --> U[Auditoria]
    S --> U
    D --> U
```

## Os três notebooks

| Notebook | Quando roda | O que faz |
|---|---|---|
| `01_create_control_group` | Uma vez por segmento, na data inicial | Filtra a OS inicial, valida chaves, escolhe `floor(10%)` chaves e persiste |
| `02_process_mailing` | Todo dia de disparo | Lê o controle, separa removidos e envio, exporta arquivos, envia |
| `03_audit_pipeline` | Depois do 02 | Reconcilia volumes, confere arquivos e o livro de envios |

## Módulos

- `config.py`: chave, percentual, semente, prefixo, segmentos (datas e OS fictícias).
- `segmentation.py`: elegibilidade, política de chaves nulas, seleção, persistência, exclusão.
- `file_export.py`: nome seguro, exportação, hash, manifesto.
- `dispatch.py`: cliente simulado, livro-razão, tentativas, prevenção de reenvio.
- `audit.py`: reconciliação, vazamento do controle, conferência de arquivos e envio.

## Fluxo de um dia

![Dia 1 a 3](imagens/03-persistencia-controle-3-dias.png)
