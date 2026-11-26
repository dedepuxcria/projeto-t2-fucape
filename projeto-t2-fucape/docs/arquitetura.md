# Arquitetura de Engenharia — Decisões Técnicas

## Visão Geral

```mermaid
flowchart TD
    API["DummyJSON API"] -->|limit/skip + Backoff| DAG1["DAG 1: Ingestão"]
    DAG1 -->|JSONL idempotente| RAW["Raw/Bronze<br>(partição por data)"]
    RAW --> DAG2["DAG 2: Consolidação"]
    DAG2 -->|UPSERT| DW[("DW Postgres<br>Star Schema")]
    DW --> APP["Painel Streamlit"]
    DW --> IDX["Índice Invertido<br>BM25 + WAND"]
    IDX --> APP
```

## Decisões e Justificativas

### 1. Orquestração — Airflow com `LocalExecutor`
Escolhido o `LocalExecutor` em vez de `CeleryExecutor` por ser mais leve para execução
local (dispensa Redis e workers Celery), mantendo Scheduler, Webserver e Triggerer.
Dependências extras instaladas via `_PIP_ADDITIONAL_REQUIREMENTS` para simplicidade;
em produção, usaríamos uma imagem Docker própria.

### 2. Persistência — Volumes Docker
Dois Postgres separados: um para **metadados** do Airflow e outro dedicado ao
**Data Warehouse**. Ambos em volumes nomeados (`pg-meta-data`, `pg-dw-data`), garantindo
que `docker compose down` (sem `-v`) preserve os dados. O DW é exposto em `localhost:5433`
para o painel e ferramentas externas (DBeaver).

### 3. Resiliência de Ingestão (DAG 1)
- **Paginação** por offset dinâmico (`limit`/`skip`), descobrindo o `total` na 1ª chamada.
- **Backoff exponencial com jitter**: `espera = BACKOFF_BASE ** tentativa + aleatório`,
  respeitando o cabeçalho `Retry-After` quando presente.
- **Status retentáveis**: `429` (rate limit), `5xx` e falhas de rede/timeout.
- **Dupla camada de retry**: no cliente HTTP (fino) e no nível da task do Airflow (`retries=2`).

### 4. Idempotência (dois níveis)
- **Raw:** partição por data (`dt=YYYY-MM-DD`) sobrescrita a cada execução — reexecutar a
  mesma data é um *delete-insert* natural da partição, sem duplicatas.
- **DW:** `UPSERT` por chave natural nas dimensões e por `nk_avaliacao` na fato.

### 5. Recuperação de Informação — BM25 + WAND
O corpus pesquisável é o texto das reviews enriquecido com o título do produto, lido
diretamente do DW. O índice invertido mantém postagens ordenadas por `doc_id` (pré-requisito
do WAND) e um *upper bound* exato por termo, permitindo poda dinâmica **segura** (sem perda
de relevância). O baseline exaustivo serve de referência cronometrada.

## Encadeamento das DAGs
A DAG 1 roda `@daily`; a DAG 2 roda às `03:00` (logo após), lendo a partição mais recente.
Alternativas equivalentes: `TriggerDagRunOperator` ou *Dataset Sensors* (encadeamento por
evento), facilmente plugáveis no mesmo desenho.
