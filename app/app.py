"""
Painel Analítico Executivo — T2 (Streamlit)
===========================================
Consome diretamente o Data Warehouse (Star Schema) e expõe:
  1) Visão Analítica de Negócios  (KPIs + gráficos do Star Schema)
  2) Módulo Interativo de Busca Textual  (BM25 + WAND)
  3) Aba de Engenharia & Benchmark  (Antes vs. Depois, Speedup, Poda)

Executar:  streamlit run app/app.py
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

# Torna o pacote src/ importável
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from search_engine.common import InvertedIndex  # noqa: E402
from search_engine.optimized import buscar_wand  # noqa: E402
from search_engine.benchmark import rodar_suite  # noqa: E402

DW_CONN = os.environ.get(
    "DW_CONN", "postgresql://dw_user:dw_pass@localhost:5433/ecommerce_dw"
)

st.set_page_config(page_title="T2 — E-commerce Analytics + Busca WAND",
                   page_icon="🔎", layout="wide")


# --------------------------------------------------------------------------- #
#  Acesso a dados (com cache)
# --------------------------------------------------------------------------- #
@st.cache_resource(show_spinner=False)
def get_engine():
    from sqlalchemy import create_engine
    return create_engine(DW_CONN)


@st.cache_data(ttl=300, show_spinner=False)
def carregar_kpis() -> dict:
    eng = get_engine()
    q = """
        SELECT COUNT(*) AS total_reviews,
               ROUND(AVG(nota_avaliacao),2) AS nota_media,
               COUNT(DISTINCT sk_produto) AS produtos,
               COUNT(DISTINCT sk_cliente) AS clientes
        FROM dw.fato_avaliacao
    """
    return pd.read_sql(q, eng).iloc[0].to_dict()


@st.cache_data(ttl=300, show_spinner=False)
def carregar_por_categoria() -> pd.DataFrame:
    eng = get_engine()
    return pd.read_sql(
        """
        SELECT c.nome_categoria AS categoria,
               COUNT(*) AS reviews,
               ROUND(AVG(f.nota_avaliacao),2) AS nota_media
        FROM dw.fato_avaliacao f
        JOIN dw.dim_categoria c ON c.sk_categoria = f.sk_categoria
        GROUP BY c.nome_categoria
        ORDER BY reviews DESC
        """, eng)


@st.cache_data(ttl=300, show_spinner=False)
def carregar_por_tempo() -> pd.DataFrame:
    eng = get_engine()
    return pd.read_sql(
        """
        SELECT t.ano, t.mes, t.nome_mes,
               COUNT(*) AS reviews,
               ROUND(AVG(f.nota_avaliacao),2) AS nota_media
        FROM dw.fato_avaliacao f
        JOIN dw.dim_tempo t ON t.sk_tempo = f.sk_tempo
        GROUP BY t.ano, t.mes, t.nome_mes
        ORDER BY t.ano, t.mes
        """, eng)


@st.cache_resource(show_spinner="Indexando corpus do DW...")
def construir_indice() -> InvertedIndex:
    """Carrega o corpus do DW e constrói o índice invertido uma única vez."""
    from search_engine.common import carregar_corpus_do_dw
    docs = carregar_corpus_do_dw(DW_CONN)
    return InvertedIndex.build(docs)


@st.cache_data(ttl=300, show_spinner=False)
def textos_por_doc() -> dict:
    """Mapa sk_avaliacao -> (titulo, comentario, nota) para exibir resultados."""
    eng = get_engine()
    df = pd.read_sql(
        """
        SELECT f.sk_avaliacao, p.titulo, f.texto_comentario, f.nota_avaliacao
        FROM dw.fato_avaliacao f
        JOIN dw.dim_produto p ON p.sk_produto = f.sk_produto
        """, eng)
    return {int(r.sk_avaliacao): (r.titulo, r.texto_comentario, r.nota_avaliacao)
            for r in df.itertuples()}


# --------------------------------------------------------------------------- #
#  Layout
# --------------------------------------------------------------------------- #
st.title("🔎 E-commerce Analytics + Busca Textual Otimizada (WAND)")
st.caption("Trabalho Prático 2 — FUCAPE · Star Schema de Kimball + BM25/WAND")

try:
    get_engine().connect().close()
except Exception as exc:
    st.error(f"Não consegui conectar ao Data Warehouse em `{DW_CONN}`.\n\n"
             f"Suba o ambiente (`docker compose up -d`) e rode as DAGs antes.\n\n"
             f"Detalhe: {exc}")
    st.stop()

aba1, aba2, aba3 = st.tabs(["📊 Visão de Negócio", "🔍 Busca Textual", "⚙️ Engenharia & Benchmark"])

# ---- Aba 1: Visão Analítica de Negócio ----
with aba1:
    try:
        k = carregar_kpis()
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Total de Avaliações", f"{int(k['total_reviews']):,}".replace(",", "."))
        c2.metric("Nota Média", k["nota_media"])
        c3.metric("Produtos", int(k["produtos"]))
        c4.metric("Clientes", int(k["clientes"]))

        st.subheader("Avaliações por Categoria")
        cat = carregar_por_categoria()
        st.plotly_chart(
            px.bar(cat, x="categoria", y="reviews", color="nota_media",
                   color_continuous_scale="Blues", text="reviews"),
            use_container_width=True)

        st.subheader("Evolução Temporal das Avaliações")
        tmp = carregar_por_tempo()
        if not tmp.empty:
            tmp["periodo"] = tmp["ano"].astype(str) + "-" + tmp["mes"].astype(str).str.zfill(2)
            st.plotly_chart(
                px.line(tmp, x="periodo", y="reviews", markers=True),
                use_container_width=True)
    except Exception as exc:
        st.warning(f"DW ainda sem dados? Rode as DAGs. ({exc})")

# ---- Aba 2: Busca Textual Interativa ----
with aba2:
    st.subheader("Busca por relevância (BM25 + poda WAND)")
    consulta = st.text_input("Digite termos para buscar nos reviews:",
                             placeholder="ex.: wireless phone battery")
    topk = st.slider("Quantidade de resultados (Top-K)", 5, 30, 10)

    if consulta:
        idx = construir_indice()
        mapa = textos_por_doc()
        resultados, docs_pontuados = buscar_wand(idx, consulta, k=topk)
        st.caption(f"{len(resultados)} resultados · {docs_pontuados} documentos "
                   f"pontuados de {idx.N} (poda WAND).")
        for doc_id, score in resultados:
            titulo, comentario, nota = mapa.get(doc_id, ("?", "", None))
            with st.container(border=True):
                st.markdown(f"**{titulo}**  ·  ⭐ {nota}  ·  `score={score:.3f}`")
                st.write(comentario)

# ---- Aba 3: Engenharia & Benchmark ----
with aba3:
    st.subheader("Benchmark: Baseline Exaustivo vs. WAND")
    st.caption("Medição real em milissegundos com time.perf_counter().")

    consultas_teste = st.text_area(
        "Consultas de teste (uma por linha):",
        value="wireless phone\nbattery charger\nleather bag\nsmart watch\ngood quality",
    ).strip().splitlines()

    if st.button("▶️ Rodar benchmark"):
        idx = construir_indice()
        with st.spinner("Cronometrando..."):
            res = rodar_suite(idx, [c for c in consultas_teste if c.strip()],
                              k=10, repeticoes=7)
        df = pd.DataFrame([r.__dict__ for r in res])
        df = df.rename(columns={
            "consulta": "Consulta", "tempo_baseline_ms": "Baseline (ms)",
            "tempo_wand_ms": "WAND (ms)", "delta_percentual": "Δ%",
            "speedup": "Speedup ×", "docs_wand": "Docs WAND",
            "docs_baseline": "Docs Base", "taxa_poda_pct": "Poda %",
            "top_identico": "Top-K OK",
        })

        cA, cB, cC = st.columns(3)
        cA.metric("Δ% médio", f"{df['Δ%'].mean():.1f}%")
        cB.metric("Speedup médio", f"{df['Speedup ×'].mean():.2f}×")
        cC.metric("Poda média", f"{df['Poda %'].mean():.1f}%")

        st.dataframe(
            df[["Consulta", "Baseline (ms)", "WAND (ms)", "Δ%",
                "Speedup ×", "Poda %", "Top-K OK"]],
            use_container_width=True, hide_index=True)

        st.plotly_chart(
            px.bar(df, x="Consulta", y=["Baseline (ms)", "WAND (ms)"],
                   barmode="group", title="Tempo de resposta (ms): Antes vs. Depois"),
            use_container_width=True)
