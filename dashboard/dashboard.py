"""
dashboard.py
------------
Dashboard Streamlit — atualiza a cada 3 segundos lendo alertas.json.

Execute em terminal separado:
    streamlit run dashboard/dashboard.py
"""

import json
import os
import time
from datetime import datetime

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

ALERTAS_PATH = "data/alertas.json"
REFRESH_SEG  = 3

st.set_page_config(
    page_title="Monitoramento de Glicose",
    page_icon="🩺",
    layout="wide",
)


def carregar_alertas():
    if not os.path.exists(ALERTAS_PATH):
        return pd.DataFrame()
    try:
        with open(ALERTAS_PATH) as f:
            dados = json.load(f)
        if not dados:
            return pd.DataFrame()
        df = pd.DataFrame(dados)
        df["timestamp"] = pd.to_datetime(df["timestamp"])
        return df.sort_values("timestamp", ascending=False)
    except Exception:
        return pd.DataFrame()


def main():
    st.title("🩺 Monitoramento de Glicose em Tempo Real")
    st.caption(
        f"Atualizado: {datetime.now().strftime('%d/%m/%Y %H:%M:%S')} "
        f"— refresh a cada {REFRESH_SEG}s"
    )

    df = carregar_alertas()

    if df.empty:
        st.info(
            "⏳ Aguardando dados do Spark Streaming...\n\n"
            "Certifique-se de que o `producer.py` e o `streaming.py` estão rodando."
        )
        time.sleep(REFRESH_SEG)
        st.rerun()

    # ── KPIs ─────────────────────────────────────────────────────────────────
    total   = len(df)
    normais = (df["risco"] == "Normal").sum()
    atencao = (df["risco"] == "Atenção").sum()
    critico = (df["risco"] == "Crítico").sum()
    g_media = df["glicose"].mean()

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("📋 Total Alertas",   total)
    c2.metric("🟢 Normal",          normais)
    c3.metric("🟡 Atenção",         atencao)
    c4.metric("🔴 Crítico",         critico)
    c5.metric("📈 Glicose Média",   f"{g_media:.1f} mg/dL")

    st.divider()

    # ── Gráfico temporal + Pizza ──────────────────────────────────────────────
    col1, col2 = st.columns([2, 1])

    with col1:
        st.subheader("📉 Glicose ao Longo do Tempo (top 5 pacientes)")
        top5 = df["patient_id"].value_counts().head(5).index.tolist()
        cores = ["#60a5fa", "#f472b6", "#34d399", "#fb923c", "#a78bfa"]

        fig = go.Figure()
        for idx, pac in enumerate(top5):
            d = df[df["patient_id"] == pac].sort_values("timestamp")
            fig.add_trace(go.Scatter(
                x=d["timestamp"], y=d["glicose"],
                mode="lines+markers", name=pac,
                line=dict(color=cores[idx], width=2),
                marker=dict(size=5),
            ))

        fig.add_hline(y=126, line_dash="dash", line_color="#ef4444",
                      annotation_text="Crítico ≥126")
        fig.add_hline(y=100, line_dash="dash", line_color="#eab308",
                      annotation_text="Atenção ≥100")

        fig.update_layout(
            paper_bgcolor="#0f0f1a", plot_bgcolor="#0f0f1a",
            font_color="#e2e8f0", height=350,
            margin=dict(l=20, r=20, t=20, b=20),
            xaxis=dict(gridcolor="#2d2d3d"),
            yaxis=dict(gridcolor="#2d2d3d", title="mg/dL"),
        )
        st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("🎯 Distribuição de Risco")
        fig_pizza = go.Figure(go.Pie(
            labels=["Normal", "Atenção", "Crítico"],
            values=[normais, atencao, critico],
            marker_colors=["#22c55e", "#eab308", "#ef4444"],
            hole=0.5, textinfo="label+percent",
        ))
        fig_pizza.update_layout(
            paper_bgcolor="#0f0f1a", font_color="#e2e8f0",
            showlegend=False, height=350,
            margin=dict(l=20, r=20, t=20, b=20),
        )
        st.plotly_chart(fig_pizza, use_container_width=True)

    # ── Dispersão HbA1c × Glicose ─────────────────────────────────────────────
    st.subheader("🔬 HbA1c × Glicose por Classificação")
    fig_s = go.Figure()
    for risco, cor in [("Normal","#22c55e"),("Atenção","#eab308"),("Crítico","#ef4444")]:
        sub = df[df["risco"] == risco]
        if not sub.empty:
            fig_s.add_trace(go.Scatter(
                x=sub["HbA1c"], y=sub["glicose"],
                mode="markers", name=risco,
                marker=dict(color=cor, size=7, opacity=0.7),
                text=sub["patient_id"],
                hovertemplate="<b>%{text}</b><br>HbA1c: %{x:.1f}<br>Glicose: %{y:.1f}<extra></extra>",
            ))

    fig_s.add_vrect(x0=5.7, x1=6.5, fillcolor="#eab308", opacity=0.08,
                    line_width=0, annotation_text="Pré-diabetes")
    fig_s.add_vrect(x0=6.5, x1=15,  fillcolor="#ef4444", opacity=0.08,
                    line_width=0, annotation_text="Diabetes")
    fig_s.add_hline(y=126, line_dash="dot", line_color="#ef4444", line_width=1)
    fig_s.add_hline(y=100, line_dash="dot", line_color="#eab308", line_width=1)

    fig_s.update_layout(
        paper_bgcolor="#0f0f1a", plot_bgcolor="#0f0f1a",
        font_color="#e2e8f0", height=380,
        margin=dict(l=20, r=20, t=20, b=20),
        xaxis=dict(title="HbA1c (%)", gridcolor="#2d2d3d"),
        yaxis=dict(title="Glicose (mg/dL)", gridcolor="#2d2d3d"),
    )
    st.plotly_chart(fig_s, use_container_width=True)

    # ── Tabela de alertas recentes ────────────────────────────────────────────
    st.subheader("⚠️ Alertas Recentes (Atenção e Crítico)")
    df_al = df[df["risco"] != "Normal"].head(20).copy()

    if df_al.empty:
        st.success("✅ Nenhum alerta ativo no momento.")
    else:
        df_al["timestamp"] = df_al["timestamp"].dt.strftime("%d/%m %H:%M:%S")
        df_al["confianca"] = df_al["confianca"].apply(lambda x: f"{x:.1f}%")
        df_al["glicose"]   = df_al["glicose"].apply(lambda x: f"{x:.1f}")
        st.dataframe(
            df_al[["timestamp","patient_id","glicose","HbA1c","estado","risco","confianca"]]
            .rename(columns={
                "timestamp":  "Horário",
                "patient_id": "Paciente",
                "glicose":    "Glicose (mg/dL)",
                "HbA1c":      "HbA1c (%)",
                "estado":     "Estado",
                "risco":      "Classificação",
                "confianca":  "Confiança",
            }),
            use_container_width=True,
            hide_index=True,
        )

    time.sleep(REFRESH_SEG)
    st.rerun()


if __name__ == "__main__":
    main()