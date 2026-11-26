"""
Infraestrutura compartilhada do motor de busca: tokenização, índice
invertido e scoring BM25. Usado tanto pela busca Baseline (exaustiva)
quanto pela busca Otimizada (WAND).
"""
from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from typing import Dict, List, Tuple

# Stopwords mínimas (PT + EN) — suficiente para o experimento
STOPWORDS = {
    "a", "o", "e", "de", "da", "do", "em", "um", "uma", "os", "as", "para",
    "com", "no", "na", "por", "que", "se", "the", "and", "of", "to", "in",
    "is", "it", "this", "that", "for", "on", "with", "was", "are", "very",
}

_TOKEN_RE = re.compile(r"[a-zá-úâ-ûã-õç0-9]+", re.IGNORECASE)


def tokenize(texto: str) -> List[str]:
    """Normaliza (minúsculas), extrai tokens alfanuméricos e remove stopwords."""
    if not texto:
        return []
    tokens = _TOKEN_RE.findall(texto.lower())
    return [t for t in tokens if t not in STOPWORDS and len(t) > 1]


@dataclass
class Posting:
    doc_id: int
    tf: int


@dataclass
class InvertedIndex:
    """Índice invertido com estatísticas para BM25.

    - postings: termo -> lista de Posting ORDENADA por doc_id (requisito do WAND).
    - doc_len:  doc_id -> nº de tokens do documento.
    - doc_text: doc_id -> texto original (para exibição nos resultados).
    """
    k1: float = 1.5
    b: float = 0.75
    postings: Dict[str, List[Posting]] = field(default_factory=dict)
    doc_len: Dict[int, int] = field(default_factory=dict)
    doc_text: Dict[int, str] = field(default_factory=dict)
    N: int = 0
    avgdl: float = 0.0
    # Upper bound de contribuição BM25 por termo (usado pela poda WAND)
    term_ub: Dict[str, float] = field(default_factory=dict)

    # ------------------------------------------------------------------ build
    @classmethod
    def build(cls, docs: List[Tuple[int, str]], k1: float = 1.5, b: float = 0.75) -> "InvertedIndex":
        """Constrói o índice a partir de uma lista de (doc_id, texto)."""
        idx = cls(k1=k1, b=b)
        temp: Dict[str, Dict[int, int]] = {}  # termo -> {doc_id: tf}

        soma_len = 0
        for doc_id, texto in docs:
            tokens = tokenize(texto)
            idx.doc_len[doc_id] = len(tokens)
            idx.doc_text[doc_id] = texto
            soma_len += len(tokens)
            tf_local: Dict[str, int] = {}
            for tok in tokens:
                tf_local[tok] = tf_local.get(tok, 0) + 1
            for tok, tf in tf_local.items():
                temp.setdefault(tok, {})[doc_id] = tf

        idx.N = len(idx.doc_len)
        idx.avgdl = (soma_len / idx.N) if idx.N else 0.0

        # Materializa postings ordenados por doc_id
        for termo, docmap in temp.items():
            lista = [Posting(d, tf) for d, tf in sorted(docmap.items())]
            idx.postings[termo] = lista

        # Precalcula o upper bound exato de cada termo (máx. contribuição BM25)
        for termo, lista in idx.postings.items():
            idx.term_ub[termo] = max(idx.bm25_term(termo, p.doc_id, p.tf) for p in lista)

        return idx

    # ------------------------------------------------------------------ score
    def idf(self, termo: str) -> float:
        df = len(self.postings.get(termo, []))
        if df == 0:
            return 0.0
        return math.log(1 + (self.N - df + 0.5) / (df + 0.5))

    def bm25_term(self, termo: str, doc_id: int, tf: int) -> float:
        """Contribuição BM25 de um termo em um documento."""
        if tf == 0:
            return 0.0
        dl = self.doc_len[doc_id]
        denom = tf + self.k1 * (1 - self.b + self.b * dl / self.avgdl)
        return self.idf(termo) * (tf * (self.k1 + 1)) / denom


def carregar_corpus_do_dw(conn_str: str | None = None) -> List[Tuple[int, str]]:
    """Carrega o corpus pesquisável a partir do Data Warehouse.

    Documento = avaliação (review) enriquecida com o título do produto,
    identificado pela SK da fato. Requer que as DAGs já tenham populado o DW.
    """
    import os
    import psycopg2

    conn_str = conn_str or os.environ.get(
        "DW_CONN", "postgresql://dw_user:dw_pass@localhost:5433/ecommerce_dw"
    )
    conn = psycopg2.connect(conn_str)
    cur = conn.cursor()
    cur.execute(
        """
        SELECT f.sk_avaliacao,
               COALESCE(p.titulo,'') || '. ' || COALESCE(f.texto_comentario,'')
        FROM dw.fato_avaliacao f
        JOIN dw.dim_produto p ON p.sk_produto = f.sk_produto
        WHERE f.texto_comentario IS NOT NULL AND f.texto_comentario <> ''
        """
    )
    docs = [(int(r[0]), r[1]) for r in cur.fetchall()]
    cur.close()
    conn.close()
    return docs
