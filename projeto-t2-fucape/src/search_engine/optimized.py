"""
Busca OTIMIZADA (o "Depois" do benchmark) — Algoritmo WAND (Weak AND).

Poda dinâmica SEGURA sobre BM25: usando o limite superior de contribuição
de cada termo (term_ub) e o limiar θ (o K-ésimo melhor score corrente num
Min-Heap de tamanho K), o WAND determina um documento "pivô" e PULA todos
os documentos cujo score máximo possível não alcança θ — sem nunca perder
um documento que entraria no Top-K (poda exata).

Mecânica por iteração:
  1. Ordena os termos pelo doc_id corrente de seus cursores.
  2. Acumula os upper bounds até a soma atingir θ -> define o termo pivô.
  3. Se todos os cursores anteriores já estão no doc do pivô, pontua-o
     integralmente (full evaluation) e avança; senão, avança um cursor
     atrasado até o doc do pivô (pulando documentos — a PODA).

Métrica de poda: nº de full evaluations << N (documentos realmente pontuados).
"""
from __future__ import annotations

import heapq
from typing import List, Tuple

from .common import InvertedIndex, tokenize


class _Cursor:
    """Ponteiro sobre a lista de postings de um termo (ordenada por doc_id)."""
    __slots__ = ("termo", "postings", "ub", "idx", "n")

    def __init__(self, termo: str, postings, ub: float):
        self.termo = termo
        self.postings = postings
        self.ub = ub
        self.idx = 0
        self.n = len(postings)

    @property
    def doc(self) -> int:
        # DOC_INF quando esgotado
        return self.postings[self.idx].doc_id if self.idx < self.n else DOC_INF

    @property
    def tf(self) -> int:
        return self.postings[self.idx].tf if self.idx < self.n else 0

    def avancar_para(self, alvo: int) -> None:
        """Avança o cursor até o primeiro doc_id >= alvo (salto / skip)."""
        while self.idx < self.n and self.postings[self.idx].doc_id < alvo:
            self.idx += 1


DOC_INF = float("inf")


def buscar_wand(idx: InvertedIndex, consulta: str, k: int = 10) -> Tuple[List[Tuple[int, float]], int]:
    """Retorna (top_k, docs_pontuados).

    docs_pontuados: nº de 'full evaluations' (muito menor que N graças à poda).
    """
    termos = [t for t in tokenize(consulta) if t in idx.postings]
    if not termos:
        return [], 0

    cursores = [_Cursor(t, idx.postings[t], idx.term_ub[t]) for t in termos]

    heap: List[Tuple[float, int]] = []   # min-heap de (score, doc_id), tamanho <= k
    theta = 0.0                          # limiar: K-ésimo melhor score corrente
    docs_pontuados = 0

    while True:
        # Remove cursores esgotados
        ativos = [c for c in cursores if c.idx < c.n]
        if not ativos:
            break

        # 1) Ordena pelos doc_ids correntes
        ativos.sort(key=lambda c: c.doc)

        # 2) Acumula upper bounds até atingir theta -> termo pivô
        soma_ub = 0.0
        pivot = None
        for c in ativos:
            soma_ub += c.ub
            if soma_ub >= theta:
                pivot = c
                break

        if pivot is None:
            # Nem somando todos os UBs alcança theta -> nada mais pode entrar
            break

        pivot_doc = pivot.doc

        # 3) Decide: pontuar o pivô ou pular (poda)
        if ativos[0].doc == pivot_doc:
            # Todos os cursores anteriores já estão no pivô -> avaliação completa
            score = 0.0
            for c in ativos:
                if c.doc == pivot_doc:
                    score += idx.bm25_term(c.termo, pivot_doc, c.tf)
                else:
                    break
            docs_pontuados += 1

            # Atualiza o Min-Heap Top-K
            if len(heap) < k:
                heapq.heappush(heap, (score, pivot_doc))
            elif score > heap[0][0]:
                heapq.heapreplace(heap, (score, pivot_doc))
            # θ sobe para o menor score do heap cheio (aperta a poda)
            if len(heap) >= k:
                theta = heap[0][0]

            # Avança todos os cursores que estavam no pivô
            for c in ativos:
                if c.doc == pivot_doc:
                    c.avancar_para(pivot_doc + 1)
        else:
            # PODA: avança um cursor atrasado até o doc do pivô (pula documentos)
            for c in ativos:
                if c.doc < pivot_doc:
                    c.avancar_para(pivot_doc)
                    break

    # Ordena o heap final (apenas K itens) por relevância decrescente
    resultado = sorted(heap, key=lambda x: x[1], reverse=True)
    resultado.sort(key=lambda x: x[0], reverse=True)
    return [(d, s) for s, d in resultado], docs_pontuados
