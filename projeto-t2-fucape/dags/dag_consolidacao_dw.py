"""
DAG 2 — Consolidação e Carga Analítica no Data Warehouse (Star Schema)
======================================================================
Pilar de Modelagem Informacional (Kimball) do T2.

Fluxo:
  ler_raw  ->  carregar_dimensoes_e_fato  ->  registrar_auditoria

Garantias demonstradas:
  * Limpeza, deduplicação e tipagem dos dados brutos.
  * Criação de Surrogate Keys (SK) nas dimensões.
  * IDEMPOTÊNCIA de carga: dimensões via UPSERT por chave natural
    (ON CONFLICT ... DO UPDATE) e fato via UPSERT por nk_avaliacao,
    de modo que reexecuções NÃO inflam as métricas.

Encadeamento: dispara automaticamente após a DAG 1 concluir, via Dataset
(poderia ser TriggerDagRunOperator; aqui usamos agendamento diário logo após).
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import sys
from datetime import datetime
from pathlib import Path

from airflow.decorators import dag, task

sys.path.insert(0, "/opt/airflow/src")

logger = logging.getLogger(__name__)
RAW_PATH = os.environ.get("RAW_PATH", "/opt/airflow/data/raw")

MESES_PT = ["", "Janeiro", "Fevereiro", "Março", "Abril", "Maio", "Junho",
            "Julho", "Agosto", "Setembro", "Outubro", "Novembro", "Dezembro"]
DIAS_PT = ["Segunda", "Terça", "Quarta", "Quinta", "Sexta", "Sábado", "Domingo"]


def _hash(*partes: str) -> str:
    """Hash estável (md5) usado para chaves naturais e anonimização."""
    base = "||".join(str(p) for p in partes)
    return hashlib.md5(base.encode("utf-8")).hexdigest()


default_args = {
    "owner": "fielcellia",
    "retries": 2,
    "retry_delay": __import__("datetime").timedelta(minutes=1),
}


@dag(
    dag_id="dag_consolidacao_dw",
    description="DAG 2: consolida o Raw em Star Schema de Kimball (carga idempotente)",
    schedule="0 3 * * *",            # 03h: logo após a DAG 1 (@daily à meia-noite)
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["t2", "dw", "kimball", "star-schema"],
)
def pipeline_consolidacao_dw():

    @task()
    def ler_raw(**context) -> list[dict]:
        """Lê a partição mais recente da camada Raw (JSONL)."""
        base = Path(RAW_PATH) / "products"
        if not base.exists():
            raise FileNotFoundError(f"Camada Raw não encontrada em {base}. Rode a DAG 1 antes.")

        # Pega a partição de data mais recente disponível
        particoes = sorted(base.glob("dt=*"), reverse=True)
        if not particoes:
            raise FileNotFoundError("Nenhuma partição dt=* encontrada no Raw.")

        arquivo = particoes[0] / "products.jsonl"
        produtos = []
        with arquivo.open(encoding="utf-8") as fh:
            for linha in fh:
                linha = linha.strip()
                if linha:
                    produtos.append(json.loads(linha))
        logger.info("Lidos %d produtos da partição %s", len(produtos), particoes[0].name)
        return produtos

    @task()
    def carregar_dimensoes_e_fato(produtos: list[dict]) -> int:
        """Transforma e carrega dimensões + fato com UPSERT idempotente."""
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id="dw_postgres")
        conn = hook.get_conn()
        conn.autocommit = False
        cur = conn.cursor()

        # Caches NK -> SK para evitar consultas repetidas
        cache_categoria: dict[str, int] = {}
        cache_produto: dict[int, int] = {}
        cache_cliente: dict[str, int] = {}

        def upsert_categoria(slug: str) -> int:
            if slug in cache_categoria:
                return cache_categoria[slug]
            nome = slug.replace("-", " ").title()
            cur.execute(
                """
                INSERT INTO dw.dim_categoria (nk_categoria, nome_categoria, macro_grupo)
                VALUES (%s, %s, %s)
                ON CONFLICT (nk_categoria) DO UPDATE SET nome_categoria = EXCLUDED.nome_categoria
                RETURNING sk_categoria
                """,
                (slug, nome, "Geral"),
            )
            sk = cur.fetchone()[0]
            cache_categoria[slug] = sk
            return sk

        def upsert_produto(p: dict) -> int:
            pid = int(p["id"])
            if pid in cache_produto:
                return cache_produto[pid]
            cur.execute(
                """
                INSERT INTO dw.dim_produto
                    (nk_produto_id, titulo, descricao_textual, marca,
                     preco_tabela, rating_fonte, status_estoque)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (nk_produto_id) DO UPDATE SET
                    titulo = EXCLUDED.titulo,
                    descricao_textual = EXCLUDED.descricao_textual,
                    marca = EXCLUDED.marca,
                    preco_tabela = EXCLUDED.preco_tabela,
                    rating_fonte = EXCLUDED.rating_fonte,
                    status_estoque = EXCLUDED.status_estoque
                RETURNING sk_produto
                """,
                (pid, p.get("title"), p.get("description"), p.get("brand"),
                 p.get("price"), p.get("rating"), p.get("availabilityStatus")),
            )
            sk = cur.fetchone()[0]
            cache_produto[pid] = sk
            return sk

        def upsert_cliente(email: str, nome: str) -> int:
            email_hash = _hash(email.lower())
            if email_hash in cache_cliente:
                return cache_cliente[email_hash]
            dominio = email.split("@")[-1] if "@" in email else None
            cur.execute(
                """
                INSERT INTO dw.dim_cliente (nk_email_hash, nome_reviewer, dominio_email)
                VALUES (%s, %s, %s)
                ON CONFLICT (nk_email_hash) DO UPDATE SET nome_reviewer = EXCLUDED.nome_reviewer
                RETURNING sk_cliente
                """,
                (email_hash, nome, dominio),
            )
            sk = cur.fetchone()[0]
            cache_cliente[email_hash] = sk
            return sk

        def upsert_tempo(dt: datetime) -> int:
            sk_tempo = int(dt.strftime("%Y%m%d"))
            cur.execute(
                """
                INSERT INTO dw.dim_tempo
                    (sk_tempo, data_completa, ano, trimestre, mes, nome_mes,
                     dia, dia_semana, nome_dia_semana, semana_ano, eh_fim_semana)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (sk_tempo) DO NOTHING
                """,
                (sk_tempo, dt.date(), dt.year, (dt.month - 1) // 3 + 1, dt.month,
                 MESES_PT[dt.month], dt.day, dt.weekday(), DIAS_PT[dt.weekday()],
                 int(dt.strftime("%V")), dt.weekday() >= 5),
            )
            return sk_tempo

        total_fatos = 0
        for p in produtos:
            sk_cat = upsert_categoria(p.get("category", "sem-categoria"))
            sk_prod = upsert_produto(p)

            for rev in p.get("reviews", []) or []:
                email = rev.get("reviewerEmail") or "anon@desconhecido.com"
                nome = rev.get("reviewerName") or "Anônimo"
                data_str = rev.get("date")
                try:
                    dt = datetime.fromisoformat(str(data_str).replace("Z", "+00:00"))
                except (ValueError, TypeError):
                    dt = datetime(2024, 1, 1)

                sk_cli = upsert_cliente(email, nome)
                sk_tmp = upsert_tempo(dt)

                comentario = rev.get("comment") or ""
                nk_avaliacao = _hash(p["id"], email.lower(), str(data_str))

                # UPSERT da fato por chave natural => idempotente
                cur.execute(
                    """
                    INSERT INTO dw.fato_avaliacao
                        (sk_tempo, sk_produto, sk_categoria, sk_cliente, nk_avaliacao,
                         texto_comentario, nota_avaliacao, qtd_avaliacao,
                         preco_produto_momento, comprimento_comentario)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (nk_avaliacao) DO UPDATE SET
                        texto_comentario = EXCLUDED.texto_comentario,
                        nota_avaliacao = EXCLUDED.nota_avaliacao,
                        preco_produto_momento = EXCLUDED.preco_produto_momento,
                        comprimento_comentario = EXCLUDED.comprimento_comentario,
                        dt_carga = NOW()
                    """,
                    (sk_tmp, sk_prod, sk_cat, sk_cli, nk_avaliacao,
                     comentario, rev.get("rating"), 1,
                     p.get("price"), len(comentario)),
                )
                total_fatos += 1

        conn.commit()
        cur.close()
        conn.close()
        logger.info("Carga concluída: %d linhas de fato processadas (idempotente).", total_fatos)
        return total_fatos

    @task()
    def registrar_auditoria(total: int) -> None:
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        hook = PostgresHook(postgres_conn_id="dw_postgres")
        hook.run(
            "INSERT INTO dw.ctrl_carga (dag_id, camada, registros) VALUES (%s,%s,%s)",
            parameters=("dag_consolidacao_dw", "DW", total),
        )

    produtos = ler_raw()
    total = carregar_dimensoes_e_fato(produtos)
    registrar_auditoria(total)


pipeline_consolidacao_dw()
