# Modelo Dimensional — Dicionário de Dados (Star Schema / Kimball)

## Declaração de Grão (Granularidade da Fato)

> **Cada linha da tabela `fato_avaliacao` representa UMA avaliação (review) feita
> por um cliente sobre um produto, em uma data específica.**

Essa é a menor unidade analítica do domínio: uma review individual. A partir dela,
agregamos por produto, categoria, cliente e tempo.

## Diagrama Entidade-Relacionamento

```mermaid
erDiagram
    DIM_TEMPO     ||--o{ FATO_AVALIACAO : sk_tempo
    DIM_PRODUTO   ||--o{ FATO_AVALIACAO : sk_produto
    DIM_CATEGORIA ||--o{ FATO_AVALIACAO : sk_categoria
    DIM_CLIENTE   ||--o{ FATO_AVALIACAO : sk_cliente

    DIM_TEMPO {
        int sk_tempo PK "YYYYMMDD"
        date data_completa
        int ano
        int trimestre
        int mes
        string nome_mes
        int dia
        string nome_dia_semana
        boolean eh_fim_semana
    }
    DIM_PRODUTO {
        int sk_produto PK
        int nk_produto_id "NK da fonte"
        string titulo
        text descricao_textual "corpus"
        string marca
        numeric preco_tabela
        numeric rating_fonte
    }
    DIM_CATEGORIA {
        int sk_categoria PK
        string nk_categoria "NK slug"
        string nome_categoria
        string macro_grupo
    }
    DIM_CLIENTE {
        int sk_cliente PK
        string nk_email_hash "NK anonimizada"
        string nome_reviewer
        string dominio_email
    }
    FATO_AVALIACAO {
        bigint sk_avaliacao PK
        int sk_tempo FK
        int sk_produto FK
        int sk_categoria FK
        int sk_cliente FK
        string nk_avaliacao "idempotência"
        text texto_comentario "corpus"
        smallint nota_avaliacao
        smallint qtd_avaliacao
        numeric preco_produto_momento
        int comprimento_comentario
    }
```

## Dicionário das Métricas (Tabela Fato)

| Métrica | Tipo de aditividade | Regra de agregação | Significado |
| :--- | :--- | :--- | :--- |
| `qtd_avaliacao` | **Aditiva** | `SUM` | Conta de reviews (sempre 1 por linha) |
| `comprimento_comentario` | **Aditiva** | `SUM` / `AVG` | Nº de caracteres do comentário |
| `nota_avaliacao` | **Semi-aditiva** | `AVG` (nunca `SUM`) | Nota 1–5 atribuída na review |
| `preco_produto_momento` | **Não-aditiva** | `AVG` / `MAX` | Snapshot do preço no momento |

## Chaves Substitutas (Surrogate Keys)

Todas as dimensões usam SK inteira desacoplada da fonte:
- `dim_tempo`: SK "inteligente" no formato `YYYYMMDD` (determinística, facilita idempotência).
- `dim_produto`, `dim_categoria`, `dim_cliente`: SK gerada por `IDENTITY`, com a chave de
  negócio preservada em colunas `nk_*` (ex.: `nk_produto_id`, `nk_email_hash`).

A fato referencia **exclusivamente** as SKs, nunca as chaves naturais, garantindo
desacoplamento da fonte e estabilidade do histórico.

## Idempotência de Carga

- **Dimensões:** `INSERT ... ON CONFLICT (nk_*) DO UPDATE` (upsert por chave natural).
- **Fato:** `INSERT ... ON CONFLICT (nk_avaliacao) DO UPDATE`, onde `nk_avaliacao` é o
  hash de `(produto_id + email + data)`. Reexecutar a DAG 2 **atualiza** as linhas em vez
  de duplicá-las, mantendo as métricas íntegras.
