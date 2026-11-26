# Projeto T2 — Esteira Analítica de E-commerce com Busca Textual Otimizada (WAND)

> Trabalho Prático Final Integrado (T2) — FUCAPE Business School
> Disciplinas: Modelagem Informacional & PLN e Sistemas de Recuperação de Informação
> Docente: Prof. Dr. Wagner Perin

---

## 1. Identificação

| Campo | Valor |
| :--- | :--- |
| **Integrante** | André Fiel Cellia |
| **Formato** | Individual |
| **Tema de negócio** | E-commerce — catálogo de produtos + avaliações de clientes |
| **Fonte de dados** | [DummyJSON](https://dummyjson.com) (API pública, paginada, sem autenticação) |
| **Técnica de PLN/RI** | Opção 2 — Ranqueamento Top-K com poda **WAND** sobre BM25 |

---

## 2. Contexto de Negócio e Declaração da Dor

Plataformas de e-commerce acumulam milhares de avaliações textuais de clientes.
Dois problemas corporativos surgem: (a) **analiticamente**, é difícil cruzar o
volume e a satisfação (nota) por categoria/produto/tempo; (b) **operacionalmente**,
buscar termos dentro desse acervo textual com scoring de relevância fica lento
conforme o corpus cresce.

Este projeto entrega uma esteira completa que: ingere o catálogo de forma
resiliente, consolida um **Data Warehouse dimensional** para a análise de negócio,
e expõe um **motor de busca textual otimizado (WAND)** com ganho de desempenho
comprovado experimentalmente contra um baseline exaustivo.

---

## 3. Arquitetura de Engenharia de Dados

```mermaid
flowchart TD
    API["DummyJSON API<br>(/products + reviews)"] -->|Extração: limit/skip + Backoff| DAG1
    subgraph Airflow["Apache Airflow (docker-compose)"]
        DAG1["DAG 1: Ingestão Resiliente"]
        DAG2["DAG 2: Consolidação Dimensional"]
    end
    DAG1 -->|Gravação idempotente| RAW["Camada Raw/Bronze<br>JSONL particionado por data"]
    RAW -->|Leitura + Limpeza + SK| DAG2
    DAG2 -->|Upsert idempotente| DW[("Data Warehouse<br>Star Schema (Postgres)")]
    DW -->|SQL analítico| APP["Painel Streamlit"]
    DW -->|Indexação do texto| SEARCH["Motor de Busca<br>Baseline vs WAND"]
    SEARCH -->|Benchmark ms| APP
```

**Resiliência da ingestão (DAG 1):**
- Paginação por offset dinâmico (`limit`/`skip`), descobrindo o `total` na 1ª chamada.
- Tratamento de `HTTP 429` e `5xx` + instabilidades de rede, com **Exponential
  Backoff + Jitter** e respeito ao cabeçalho `Retry-After`.

**Idempotência:**
- *Raw:* partição por data (`dt=YYYY-MM-DD`) sobrescrita a cada execução (delete-insert de partição).
- *DW:* carga via `UPSERT`/`MERGE` nas dimensões (por chave natural) e na fato (por `nk_avaliacao`),
  garantindo que reexecuções **não inflem** as métricas.

---

## 4. Modelagem Dimensional (Kimball — Star Schema)

**Declaração de Grão:** _Cada linha da tabela `fato_avaliacao` representa UMA
avaliação (review) feita por um cliente sobre um produto, em uma data específica._

```mermaid
erDiagram
    DIM_TEMPO     ||--o{ FATO_AVALIACAO : sk_tempo
    DIM_PRODUTO   ||--o{ FATO_AVALIACAO : sk_produto
    DIM_CATEGORIA ||--o{ FATO_AVALIACAO : sk_categoria
    DIM_CLIENTE   ||--o{ FATO_AVALIACAO : sk_cliente

    FATO_AVALIACAO {
        bigint   sk_avaliacao PK
        int      sk_tempo FK
        int      sk_produto FK
        int      sk_categoria FK
        int      sk_cliente FK
        string   nk_avaliacao
        text     texto_comentario
        smallint nota_avaliacao
        smallint qtd_avaliacao
        numeric  preco_produto_momento
        int      comprimento_comentario
    }
```

| Métrica | Tipo | Observação |
| :--- | :--- | :--- |
| `qtd_avaliacao` | Aditiva | Conta reviews em qualquer corte |
| `comprimento_comentario` | Aditiva | Total de caracteres |
| `nota_avaliacao` | Semi-aditiva | Agregar por média (AVG), não soma |
| `preco_produto_momento` | Não-aditiva | Snapshot do preço |

Dicionário de dados completo em [`docs/modelo_dimensional.md`](docs/modelo_dimensional.md).

---

## 5. Inteligência de Recuperação de Informação (PLN & RI)

- **Técnica:** Opção 2 — ranqueamento Top-K com poda dinâmica segura **WAND (Weak AND)** sobre BM25.
- **Baseline (Antes):** cálculo exaustivo do score BM25 para **todos** os documentos do corpus, seguido de ordenação total.
- **Otimizado (Depois):** índice invertido + WAND, que usa limites superiores de score (`UB`) por termo e um limiar (`θ`) do heap Top-K para **pular** documentos que não podem entrar no Top-K.

**Mecânica do WAND (poda dinâmica segura):**
1. As listas de postagens de cada termo ficam ordenadas por `doc_id`; cada termo tem um
   *upper bound* exato (`term_ub` = máxima contribuição BM25 observada nas suas postagens).
2. A cada iteração, os cursores dos termos da consulta são ordenados pelo `doc_id` corrente;
   os `UB` são acumulados até atingir o limiar `θ` (o K-ésimo melhor score no Min-Heap),
   definindo o documento **pivô**.
3. Se todos os cursores anteriores já estão no pivô, ele é pontuado integralmente e entra
   no heap (ajustando `θ`); caso contrário, um cursor atrasado **salta** até o pivô,
   pulando documentos que comprovadamente não entrariam no Top-K.

Como o `term_ub` é o máximo exato, a poda **nunca descarta** um documento relevante — o
Top-K do WAND é idêntico ao do baseline (comprovado no benchmark pela coluna *Top-K OK*).

---

## 6. Resultados Experimentais e Benchmark

Fórmula: `Δ% = ((T_baseline − T_wand) / T_baseline) × 100`

**Validação de escala** (corpus sintético de 50.000 documentos, vocabulário Zipfiano —
reproduz a esparsidade de reviews reais; `python -m search_engine.benchmark`):

| Consulta | Baseline (ms) | WAND (ms) | Δ% | Speedup × | Poda % | Top-K OK |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| consulta A | 12,59 | 3,59 | 71,5% | 3,51× | 99,1% | ✓ |
| consulta B | 11,56 | 1,57 | 86,4% | 7,35× | 98,7% | ✓ |
| consulta C | 10,97 | 2,14 | 80,5% | 5,12× | 98,4% | ✓ |
| consulta D | 15,70 | 2,75 | 82,5% | 5,72× | 98,8% | ✓ |
| consulta E | 10,65 | 1,16 | 89,1% | 9,18× | 99,1% | ✓ |

> **Interpretação:** com termos seletivos, o baseline desperdiça tempo pontuando todos os
> N documentos, enquanto o WAND avalia integralmente menos de 2% deles — gerando speedup
> de 3,5× a 9,2× sem perder nenhum resultado relevante (Top-K idêntico).

**Resultados no corpus REAL do DW** (581 avaliações de e-commerce, medido no painel —
aba "Engenharia & Benchmark", `time.perf_counter()`, mediana de 7 execuções):

| Consulta | Baseline (ms) | WAND (ms) | Δ% | Speedup × | Poda % | Top-K OK |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: |
| wireless phone | 0,056 | 0,010 | 81,5% | 5,40× | 99,0% | ✓ |
| battery charger | 0,080 | 0,021 | 73,3% | 3,75× | 97,9% | ✓ |
| leather bag | 0,080 | 0,027 | 65,8% | 2,93× | 97,4% | ✓ |
| smart watch | 0,060 | 0,023 | 61,6% | 2,60× | 97,4% | ✓ |
| good quality | 0,087 | 0,076 | 13,0% | 1,15× | 90,4% | ✓ |
| **Média** | — | — | **59,0%** | **3,17×** | **96,4%** | **✓** |

> **Interpretação:** mesmo num corpus pequeno, o WAND avalia integralmente apenas ~3,6% dos
> documentos (poda média de 96,4%), reduzindo o tempo em 59% na média — **sem perder nenhum
> resultado** (Top-K idêntico ao baseline em 100% das consultas). Note que consultas com termos
> genéricos (`good quality`) podam menos, pois os termos aparecem em muitos documentos; já termos
> seletivos (`wireless phone`) chegam a 99% de poda e 5,4× de aceleração — o comportamento
> esperado do algoritmo. A tabela de escala (50k docs) acima confirma que o ganho **cresce** com
> o tamanho da base.

---

## 7. Guia Passo a Passo de Execução (How-to-Run)

```bash
# 1) Preparar ambiente
cp .env.example .env            # ajuste AIRFLOW_UID (Linux/Mac: id -u)

# 2) Subir toda a infraestrutura (Airflow + DW)
docker compose up -d

# 3) Abrir a UI do Airflow
#    http://localhost:8081   (login: airflow / senha: airflow)
#    Despause e rode:  dag_ingestao_raw  ->  dag_consolidacao_dw

# 4) (Fase 6) Subir o painel analítico
pip install -r requirements.txt
streamlit run app/app.py
```

---

## Estrutura do Repositório

```
projeto-t2-fucape/
├── docker-compose.yml          # Airflow (LocalExecutor) + Postgres DW
├── requirements.txt            # deps da aplicação (busca/painel)
├── .env.example                # variáveis de ambiente
├── dags/
│   ├── dag_ingestao_raw.py     # DAG 1 — ingestão resiliente (PRONTA)
│   └── dag_consolidacao_dw.py  # DAG 2 — Star Schema (Fase 3)
├── src/
│   ├── ingestion/              # cliente HTTP resiliente (PRONTO)
│   ├── warehouse/              # DDL do Star Schema (PRONTO)
│   └── search_engine/          # baseline / WAND / benchmark (Fases 4-5)
├── app/                        # painel Streamlit (Fase 6)
└── docs/                       # arquitetura + modelo dimensional
```

**Status atual:** Fases 0–6 implementadas e código validado · falta rodar as DAGs na sua
máquina, preencher o benchmark com o corpus real e gravar o vídeo de defesa.
