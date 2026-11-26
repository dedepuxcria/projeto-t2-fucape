"""
DAG 1 — Ingestão Resiliente de Dados Brutos (Camada Raw / Bronze)
=================================================================
Pilar de Engenharia e Orquestração do T2.

Fluxo:
  extrair_catalogo  ->  gravar_raw_idempotente  ->  registrar_auditoria

Garantias demonstradas:
  * Paginação por offset dinâmico (no cliente HTTP).
  * Rate limiting / 429 + Exponential Backoff com Jitter (no cliente HTTP).
  * IDEMPOTÊNCIA: a camada Raw é particionada por data de execução
    (data/raw/products/dt=YYYY-MM-DD/products.jsonl). Reexecutar a mesma
    data SOBRESCREVE a partição (delete-insert), sem gerar duplicidades.
"""
from __future__ import annotations

import json
import logging
import os
import sys
from datetime import datetime
from pathlib import Path

from airflow.decorators import dag, task

# Torna o pacote src/ importável dentro dos contêineres do Airflow
sys.path.insert(0, "/opt/airflow/src")
from ingestion.dummyjson_client import fetch_all_products  # noqa: E402

logger = logging.getLogger(__name__)

RAW_PATH = os.environ.get("RAW_PATH", "/opt/airflow/data/raw")

default_args = {
    "owner": "fielcellia",
    "retries": 2,                       # resiliência também no nível da task
    "retry_delay": __import__("datetime").timedelta(minutes=1),
}


@dag(
    dag_id="dag_ingestao_raw",
    description="DAG 1: coleta resiliente do catálogo e-commerce para a camada Raw/Bronze",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["t2", "ingestao", "bronze"],
)
def pipeline_ingestao_raw():

    @task()
    def extrair_catalogo() -> list[dict]:
        """Extrai TODO o catálogo (paginação + backoff ficam no cliente)."""
        produtos = fetch_all_products()
        logger.info("Extraídos %d produtos da fonte.", len(produtos))
        if not produtos:
            raise ValueError("Nenhum produto retornado — abortando para evitar carga vazia.")
        return produtos

    @task()
    def gravar_raw_idempotente(produtos: list[dict], **context) -> str:
        """Grava os dados brutos em JSONL particionado por data (idempotente)."""
        ds = context["ds"]  # data lógica da execução, YYYY-MM-DD
        particao = Path(RAW_PATH) / "products" / f"dt={ds}"
        particao.mkdir(parents=True, exist_ok=True)

        arquivo = particao / "products.jsonl"
        # Sobrescrita total da partição => reexecução não duplica (delete-insert)
        with arquivo.open("w", encoding="utf-8") as fh:
            for p in produtos:
                fh.write(json.dumps(p, ensure_ascii=False) + "\n")

        logger.info("Gravados %d registros brutos em %s", len(produtos), arquivo)
        return str(arquivo)

    @task()
    def registrar_auditoria(caminho: str, produtos: list[dict]) -> None:
        """Registra a execução na tabela de controle do DW (auditoria)."""
        try:
            from airflow.providers.postgres.hooks.postgres import PostgresHook
            hook = PostgresHook(postgres_conn_id="dw_postgres")
            hook.run(
                """
                INSERT INTO dw.ctrl_carga (dag_id, camada, registros)
                VALUES (%s, %s, %s)
                """,
                parameters=("dag_ingestao_raw", "RAW", len(produtos)),
            )
            logger.info("Auditoria registrada: %d registros.", len(produtos))
        except Exception as exc:  # não quebra o pipeline se o DW ainda não existir
            logger.warning("Auditoria ignorada (DW indisponível?): %s", exc)

    dados = extrair_catalogo()
    caminho = gravar_raw_idempotente(dados)
    registrar_auditoria(caminho, dados)


pipeline_ingestao_raw()
