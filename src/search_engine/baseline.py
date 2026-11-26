"""
Busca BASELINE (o "Antes" do benchmark).

Abordagem ingênua / exaustiva: calcula o score BM25 para TODOS os N
documentos da base (mesmo os que não contêm os termos da consulta,
cujo score é 0) e só então ordena para extrair o Top-K.

Complexidade: O(N * |Q|) na pontuação + O(N log N) na ordenação total.
É propositalmente não-otimizada — serve de linha de base para medir o
ganho do algoritmo WAND.
"""
from __future__ import annotations

from typing import List, Tuple

from .common import InvertedIndex, tokenize


def buscar_exaustivo(idx: InvertedIndex, consulta: str, k: int = 10) -> Tuple[List[Tuple[int, float]], int]:
    """Retorna (top_k, docs_pontuados).

    top_k: lista de (doc_id, score) ordenada por relevância decrescente.
    docs_pontuados: nº de documentos efetivamente pontuados (= N, exaustivo).
    """
    termos = [t for t in tokenize(consulta) if t in idx.postings]

    # Mapa termo -> {doc_id: tf} para lookup rápido de tf
    tf_por_termo = {
        t: {p.doc_id: p.tf for p in idx.postings[t]} for t in termos
    }

    scores: List[Tuple[int, float]] = []
    docs_pontuados = 0
    # Varre TODOS os documentos (exaustivo)
    for doc_id in idx.doc_len:
        s = 0.0
        for t in termos:
            tf = tf_por_termo[t].get(doc_id, 0)
            if tf:
                s += idx.bm25_term(t, doc_id, tf)
        docs_pontuados += 1
        if s > 0:
            scores.append((doc_id, s))

    # Ordenação total e corte Top-K
    scores.sort(key=lambda x: x[1], reverse=True)
    return scores[:k], docs_pontuados
