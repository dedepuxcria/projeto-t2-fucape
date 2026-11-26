"""
Módulo de Benchmark — Antes (Baseline exaustivo) vs. Depois (WAND).

Mede o tempo real de execução em milissegundos com time.perf_counter(),
calcula o ganho percentual (Δ%), o fator de aceleração (Speedup ×) e a
taxa de poda (% de documentos evitados pelo WAND).
"""
from __future__ import annotations

import statistics
import time
from dataclasses import dataclass, asdict
from typing import Callable, List, Tuple

from .baseline import buscar_exaustivo
from .common import InvertedIndex
from .optimized import buscar_wand


@dataclass
class ResultadoBenchmark:
    consulta: str
    k: int
    tempo_baseline_ms: float
    tempo_wand_ms: float
    delta_percentual: float          # Δ% de redução de tempo
    speedup: float                   # fator de aceleração ×
    docs_baseline: int               # documentos pontuados pelo baseline (= N)
    docs_wand: int                   # documentos pontuados pelo WAND
    taxa_poda_pct: float             # % de documentos evitados
    top_identico: bool               # WAND retornou o mesmo Top-K do baseline?


def _cronometrar(fn: Callable, repeticoes: int) -> float:
    """Executa `fn` várias vezes e devolve a MEDIANA do tempo em ms."""
    tempos = []
    for _ in range(repeticoes):
        inicio = time.perf_counter()
        fn()
        fim = time.perf_counter()
        tempos.append((fim - inicio) * 1000.0)
    return statistics.median(tempos)


def comparar_consulta(idx: InvertedIndex, consulta: str, k: int = 10,
                      repeticoes: int = 5) -> ResultadoBenchmark:
    """Roda baseline e WAND para uma consulta e consolida as métricas."""
    top_base, docs_base = buscar_exaustivo(idx, consulta, k)
    top_wand, docs_wand = buscar_wand(idx, consulta, k)

    t_base = _cronometrar(lambda: buscar_exaustivo(idx, consulta, k), repeticoes)
    t_wand = _cronometrar(lambda: buscar_wand(idx, consulta, k), repeticoes)

    delta = ((t_base - t_wand) / t_base * 100.0) if t_base > 0 else 0.0
    speedup = (t_base / t_wand) if t_wand > 0 else float("inf")
    poda = ((docs_base - docs_wand) / docs_base * 100.0) if docs_base > 0 else 0.0

    # Correção da poda segura: os SCORES do Top-K devem coincidir com o baseline.
    # (Comparar doc_ids seria frágil: com scores empatados, o conjunto de
    #  documentos no Top-K é ambíguo, mas a lista de scores tem de ser idêntica.)
    scores_base = sorted(round(s, 6) for _, s in top_base)
    scores_wand = sorted(round(s, 6) for _, s in top_wand)
    identico = scores_base == scores_wand

    return ResultadoBenchmark(
        consulta=consulta, k=k,
        tempo_baseline_ms=round(t_base, 3),
        tempo_wand_ms=round(t_wand, 3),
        delta_percentual=round(delta, 1),
        speedup=round(speedup, 2),
        docs_baseline=docs_base, docs_wand=docs_wand,
        taxa_poda_pct=round(poda, 1),
        top_identico=identico,
    )


def rodar_suite(idx: InvertedIndex, consultas: List[str], k: int = 10,
                repeticoes: int = 5) -> List[ResultadoBenchmark]:
    """Roda o benchmark para um conjunto de consultas de teste."""
    return [comparar_consulta(idx, q, k, repeticoes) for q in consultas]


def imprimir_tabela(resultados: List[ResultadoBenchmark]) -> None:
    """Imprime a tabela comparativa no console (útil para o relatório)."""
    cab = f"{'Consulta':<22}{'Base(ms)':>10}{'WAND(ms)':>10}{'Δ%':>8}{'Speedup':>9}{'Poda%':>8}{'OK':>5}"
    print(cab)
    print("-" * len(cab))
    for r in resultados:
        print(f"{r.consulta[:21]:<22}{r.tempo_baseline_ms:>10.3f}{r.tempo_wand_ms:>10.3f}"
              f"{r.delta_percentual:>7.1f}%{r.speedup:>8.2f}x{r.taxa_poda_pct:>7.1f}%"
              f"{'✓' if r.top_identico else '✗':>5}")


if __name__ == "__main__":
    # Execução direta: tenta o corpus do DW; se indisponível, usa corpus sintético.
    import sys

    sys.path.insert(0, "/opt/airflow/src")
    try:
        from common import carregar_corpus_do_dw  # type: ignore
        docs = carregar_corpus_do_dw()
        print(f"Corpus carregado do DW: {len(docs)} documentos.")
    except Exception as exc:  # fallback para teste offline (stress test de escala)
        print(f"[aviso] DW indisponível ({exc}); gerando corpus sintético realista.")
        import random
        random.seed(42)
        # Vocabulário grande com frequência Zipfiana => termos SELETIVOS,
        # reproduzindo a esparsidade de reviews reais (onde o WAND ganha).
        V = 3000
        vocab = [f"palavra{i}" for i in range(V)]
        pesos = [1.0 / (i + 1) for i in range(V)]   # Zipf: poucos comuns, muitos raros
        N = 50000
        docs = [
            (i, " ".join(random.choices(vocab, weights=pesos, k=random.randint(10, 40))))
            for i in range(N)
        ]
        # Consultas com termos de frequência média/baixa (seletivos)
        consultas = ["palavra40 palavra120", "palavra85 palavra300",
                     "palavra200 palavra60", "palavra150 palavra900 palavra45",
                     "palavra500 palavra75"]
        print(f"Corpus sintético: {N} documentos, vocabulário de {V} termos (Zipf).")
    else:
        consultas = ["wireless phone", "leather bag", "fast battery charger",
                     "smart watch bluetooth", "skin cream"]

    indice = InvertedIndex.build(docs)
    print(f"Índice: N={indice.N} docs, avgdl={indice.avgdl:.1f} tokens.\n")
    res = rodar_suite(indice, consultas, k=10, repeticoes=7)
    imprimir_tabela(res)
