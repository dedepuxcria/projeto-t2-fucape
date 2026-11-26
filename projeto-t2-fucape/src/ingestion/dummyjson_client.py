"""
Cliente HTTP resiliente para a fonte DummyJSON (catálogo e-commerce + reviews).

Demonstra, para o Pilar de Engenharia do T2:
  - Paginação robusta por offset dinâmico (parâmetros limit / skip).
  - Tratamento de Rate Limiting (HTTP 429) e instabilidades de rede.
  - Retentativas com Exponential Backoff + Jitter.

É importado tanto pela DAG 1 quanto por scripts de teste locais.
"""
from __future__ import annotations

import logging
import os
import random
import time
from typing import Dict, Iterator, List

import requests

logger = logging.getLogger(__name__)

# --- Configuração via ambiente (com defaults seguros) -----------------------
BASE_URL = os.environ.get("SOURCE_BASE_URL", "https://dummyjson.com")
PAGE_SIZE = int(os.environ.get("SOURCE_PAGE_SIZE", "30"))
MAX_RETRIES = int(os.environ.get("SOURCE_MAX_RETRIES", "5"))
BACKOFF_BASE = float(os.environ.get("SOURCE_BACKOFF_BASE", "1.5"))

# Status que justificam nova tentativa (transitórios)
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


def _sleep_backoff(attempt: int, retry_after: float | None = None) -> None:
    """Espera com Exponential Backoff + Jitter.

    tempo = BACKOFF_BASE ** attempt  (+ jitter aleatório de até 1s)
    Se o servidor enviar o cabeçalho `Retry-After` (comum em 429), ele
    é respeitado como piso do tempo de espera (polidez com a API).
    """
    expo = BACKOFF_BASE ** attempt
    jitter = random.uniform(0, 1)
    wait = max(expo + jitter, retry_after or 0)
    logger.warning("Backoff: tentativa %d, aguardando %.2fs", attempt, wait)
    time.sleep(wait)


def fetch_json(path: str, params: Dict | None = None) -> Dict:
    """GET resiliente que devolve JSON, com retentativas em falhas transitórias.

    Lança RuntimeError se esgotar as tentativas.
    """
    url = f"{BASE_URL.rstrip('/')}/{path.lstrip('/')}"
    last_exc: Exception | None = None

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(url, params=params, timeout=30)

            if resp.status_code == 200:
                return resp.json()

            if resp.status_code in RETRYABLE_STATUS:
                retry_after = resp.headers.get("Retry-After")
                retry_after = float(retry_after) if retry_after else None
                logger.warning(
                    "Status %s em %s (params=%s). Retentando...",
                    resp.status_code, url, params,
                )
                _sleep_backoff(attempt, retry_after)
                continue

            # Erros não-transitórios (ex.: 404) -> falha imediata
            resp.raise_for_status()

        except (requests.ConnectionError, requests.Timeout) as exc:
            # Instabilidade de rede -> também é retentável
            last_exc = exc
            logger.warning("Falha de rede (%s). Retentando...", exc)
            _sleep_backoff(attempt)

    raise RuntimeError(
        f"Esgotadas {MAX_RETRIES} tentativas para {url} (params={params})."
    ) from last_exc


def iter_products(page_size: int = PAGE_SIZE) -> Iterator[List[Dict]]:
    """Itera o catálogo completo paginando por offset (skip).

    Faz uma primeira chamada para descobrir o `total`, depois percorre
    todas as páginas. Entrega uma lista de produtos por página (gerador),
    para não carregar tudo em memória de uma vez.
    """
    first = fetch_json("/products", params={"limit": page_size, "skip": 0})
    total = int(first.get("total", 0))
    logger.info("Catálogo: %d produtos, página de %d.", total, page_size)

    yield first.get("products", [])

    skip = page_size
    while skip < total:
        page = fetch_json("/products", params={"limit": page_size, "skip": skip})
        batch = page.get("products", [])
        if not batch:
            break
        yield batch
        skip += page_size


def fetch_all_products(page_size: int = PAGE_SIZE) -> List[Dict]:
    """Conveniência: devolve a lista achatada de todos os produtos."""
    produtos: List[Dict] = []
    for batch in iter_products(page_size):
        produtos.extend(batch)
    return produtos


if __name__ == "__main__":
    # Teste rápido fora do Airflow:  python src/ingestion/dummyjson_client.py
    logging.basicConfig(level=logging.INFO)
    dados = fetch_all_products()
    print(f"Coletados {len(dados)} produtos.")
    if dados:
        exemplo = dados[0]
        print("Exemplo:", exemplo.get("title"),
              "| reviews:", len(exemplo.get("reviews", [])))
