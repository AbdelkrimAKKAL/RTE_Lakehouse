"""
RTE Lakehouse — Dashboard Énergie France
"""
from datetime import date, timedelta

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

import db

st.set_page_config(
    page_title="Énergie France",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="collapsed",
)

TYPE_COLORS = {
    "Nucléaire":             "#3B82F6",
    "Éolien terrestre":      "#10B981",
    "Éolien offshore":       "#059669",
    "Solaire":               "#F59E0B",
    "Hydraulique":           "#6366F1",
    "Hydraulique réservoir": "#4F46E5",
    "Pompage":               "#8B5CF6",
    "Gaz naturel":           "#EF4444",
    "Charbon":               "#6B7280",
    "Fioul":                 "#92400E",
    "Bioénergie":            "#84CC16",
    "Déchets":               "#9CA3AF",
}

CATEGORY_COLORS = {
    "Renouvelable": "#10B981",
    "Bas carbone":  "#3B82F6",
    "Fossile":      "#EF4444",
}


def safe_query(fn, *args, **kwargs):
    try:
        return fn(*args, **kwargs)
    except Exception as e:
        st.warning(f"Base de données non disponible : {e}")
        return None


def fix_dates(df: pd.DataFrame, col: str = "report_date") -> pd.DataFrame:
    """Convertit une colonne date/timestamp en date Python pure."""
    if df is not None and not df.empty and col in df.columns:
        df = df.copy()
        df[col] = pd.to_datetime(df[col]).dt.date
    return df


def no_data():
    st.info(
        "Aucune donnée disponible. Déclenche le DAG Airflow pour charger les données.",
        icon="ℹ️",
    )


st.title("⚡ Tableau de bord — Électricité en France")
st.caption("Données officielles RTE (Réseau de Transport d'Électricité) · Mise à jour chaque matin")
st.divider()

tab_overview, tab_mix, tab_trends = st.tabs([
    "Vue d'ensemble",
    "Mix énergétique",
    "Tendances",
])


# Vue d'ensemble
with tab_overview:

    latest = safe_query(db.get_latest_summary)
    trend  = fix_dates(safe_query(db.get_daily_trend, 30))

    if latest is None or latest.empty:
        no_data()
    else:
        row = latest.iloc[0]
        report_date = pd.to_datetime(row["report_date"]).date()

        st.subheader(f"Dernière journée disponible : {report_date.strftime('%d %B %Y')}")
        st.caption("Résumé de la production et de la consommation d'électricité en France pour cette journée.")

        c1, c2, c3, c4 = st.columns(4)

        c1.metric(
            "Consommation nationale",
            f"{row['total_consumption_mwh']:,.0f} MWh",
            help="Total d'électricité consommée en France sur la journée",
        )
        c2.metric(
            "Production nationale",
            f"{row['total_generation_mwh']:,.0f} MWh",
            help="Total d'électricité produite en France sur la journée",
        )
        c3.metric(
            "Part des énergies vertes",
            f"{row['renewable_pct']:.1f} %",
            f"Dont nucléaire : {row['low_carbon_pct']:.1f} % sans CO₂",
            help="Pourcentage de la production issue des sources renouvelables (éolien, solaire, hydraulique, biomasse)",
        )
        balance = row["energy_balance_mwh"]
        c4.metric(
            "Bilan électrique",
            f"{balance:+,.0f} MWh",
            "Surplus → France exportatrice" if balance > 0 else "Déficit → France importatrice",
            delta_color="normal" if balance > 0 else "inverse",
            help="Production moins consommation. Positif = la France a produit plus qu'elle n'a consommé.",
        )

        st.divider()

        if trend is not None and not trend.empty:
            df = trend.sort_values("report_date")
            n_days = len(df)

            if n_days < 2:
                st.info(
                    f"Seulement **{n_days} jour** de données disponible. "
                    "Les graphiques de tendance s'afficheront après plusieurs jours de pipeline.",
                    icon="📅",
                )
                st.subheader("Chiffres du jour")
                col1, col2 = st.columns(2)
                with col1:
                    st.metric("Production", f"{df['total_generation_mwh'].iloc[0]:,.0f} MWh")
                with col2:
                    st.metric("Consommation", f"{df['total_consumption_mwh'].iloc[0]:,.0f} MWh")
            else:
                st.subheader(f"Production vs Consommation — {n_days} derniers jours")
                st.caption("La ligne bleue = ce que la France produit. La ligne rouge = ce que la France consomme.")

                fig = go.Figure()
                fig.add_trace(go.Scatter(
                    x=df["report_date"], y=df["total_generation_mwh"],
                    name="Production", fill="tozeroy",
                    line=dict(color="#3B82F6", width=2),
                ))
                fig.add_trace(go.Scatter(
                    x=df["report_date"], y=df["total_consumption_mwh"],
                    name="Consommation",
                    line=dict(color="#EF4444", width=2, dash="dash"),
                ))
                fig.update_layout(
                    yaxis_title="MWh (mégawattheures)",
                    xaxis_tickformat="%d %b %Y",
                    legend=dict(orientation="h", y=1.1),
                    hovermode="x unified",
                    margin=dict(t=20, b=20),
                )
                st.plotly_chart(fig, use_container_width=True)

                st.subheader("Part des énergies renouvelables")
                st.caption("Plus ce chiffre est élevé, plus la France utilise des sources d'énergie propres.")

                fig2 = px.area(
                    df, x="report_date", y="renewable_pct",
                    color_discrete_sequence=["#10B981"],
                    labels={"renewable_pct": "% Renouvelable", "report_date": "Date"},
                )
                fig2.add_hline(
                    y=30, line_dash="dot", line_color="gray",
                    annotation_text="Objectif 30 %",
                )
                fig2.update_layout(
                    xaxis_tickformat="%d %b %Y",
                    yaxis_title="% de la production totale",
                    showlegend=False,
                    margin=dict(t=20, b=20),
                )
                st.plotly_chart(fig2, use_container_width=True)


# Mix énergétique
with tab_mix:

    st.caption("Détail de la production électrique par source d'énergie pour un jour donné.")

    dates_df = safe_query(db.get_available_dates)
    if dates_df is not None and not dates_df.empty:
        available = pd.to_datetime(dates_df["report_date"]).dt.date.tolist()
        selected_date = st.date_input(
            "Choisir une date",
            value=available[0],
            min_value=available[-1],
            max_value=available[0],
        )
    else:
        selected_date = date.today() - timedelta(days=1)
        st.date_input("Choisir une date", value=selected_date, disabled=True)

    y, m, d = selected_date.year, selected_date.month, selected_date.day

    hourly = safe_query(db.get_hourly_generation, y, m, d)
    conso  = safe_query(db.get_hourly_consumption, y, m, d)
    mix    = safe_query(db.get_daily_mix, y, m, d)

    if hourly is None or hourly.empty:
        no_data()
    else:
        st.subheader(f"Comment la France a produit son électricité — {selected_date.strftime('%d %B %Y')}")
        st.caption(
            "Chaque couleur représente une source d'énergie. "
            "La ligne pointillée blanche montre la consommation réelle."
        )

        fig = px.area(
            hourly,
            x="hour_ts", y="avg_mw",
            color="production_type_label",
            color_discrete_map=TYPE_COLORS,
            labels={
                "avg_mw": "Puissance (MW)",
                "hour_ts": "Heure de la journée",
                "production_type_label": "Source d'énergie",
            },
        )

        if conso is not None and not conso.empty:
            fig.add_trace(go.Scatter(
                x=conso["hour_ts"], y=conso["avg_mw"],
                name="Consommation réelle",
                line=dict(color="white", width=2, dash="dot"),
                mode="lines",
            ))

        fig.update_layout(
            hovermode="x unified",
            legend=dict(orientation="h", y=-0.25),
            margin=dict(t=10, b=80),
            yaxis_title="Puissance en MW",
        )
        st.plotly_chart(fig, use_container_width=True)

        if mix is not None and not mix.empty:
            col_left, col_right = st.columns(2)

            with col_left:
                st.subheader("Quelle source produit le plus ?")
                st.caption("Part de chaque source dans la production totale de la journée.")
                fig2 = px.pie(
                    mix,
                    names="production_type_label",
                    values="pct_of_total",
                    color="production_type_label",
                    color_discrete_map=TYPE_COLORS,
                    hole=0.4,
                )
                fig2.update_traces(textposition="inside", textinfo="percent+label")
                fig2.update_layout(showlegend=False, margin=dict(t=10))
                st.plotly_chart(fig2, use_container_width=True)

            with col_right:
                st.subheader("Énergie propre vs fossile")
                st.caption(
                    "Renouvelable = éolien, solaire, hydraulique, biomasse. "
                    "Bas carbone = nucléaire. Fossile = gaz, charbon, fioul."
                )
                cat_df = (
                    mix.groupby("energy_category")["total_mwh"]
                    .sum().reset_index()
                    .sort_values("total_mwh", ascending=False)
                )
                fig3 = px.bar(
                    cat_df,
                    x="energy_category", y="total_mwh",
                    color="energy_category",
                    color_discrete_map=CATEGORY_COLORS,
                    text_auto=".3s",
                    labels={"total_mwh": "MWh produits", "energy_category": "Type d'énergie"},
                )
                fig3.update_layout(showlegend=False, margin=dict(t=10))
                st.plotly_chart(fig3, use_container_width=True)

            st.subheader("Détail complet par source d'énergie")
            display = mix[["production_type_label", "energy_category",
                           "total_mwh", "pct_of_total"]].copy()
            display.columns = ["Source d'énergie", "Type", "Production (MWh)", "Part du total"]
            display["Production (MWh)"] = display["Production (MWh)"].map("{:,.0f}".format)
            display["Part du total"]    = display["Part du total"].map("{:.1f} %".format)
            st.dataframe(display, use_container_width=True, hide_index=True)


# Tendances
with tab_trends:

    trend90 = fix_dates(safe_query(db.get_daily_trend, 90))

    if trend90 is None or trend90.empty:
        no_data()
    else:
        df = trend90.sort_values("report_date")
        n_days = len(df)

        if n_days < 2:
            st.info(
                f"Seulement **{n_days} jour** de données. "
                "Les tendances s'afficheront après plusieurs jours de pipeline.",
                icon="📅",
            )
        else:
            st.subheader(f"Évolution sur {n_days} jours")
            st.caption(
                "Quand la ligne bleue (production) dépasse la rouge (consommation), "
                "la France exporte de l'électricité vers ses voisins."
            )

            fig = go.Figure()
            fig.add_trace(go.Scatter(
                x=df["report_date"], y=df["total_generation_mwh"],
                name="Production",
                line=dict(color="#3B82F6", width=2),
                fill="tozeroy",
            ))
            fig.add_trace(go.Scatter(
                x=df["report_date"], y=df["total_consumption_mwh"],
                name="Consommation",
                line=dict(color="#EF4444", width=2, dash="dash"),
            ))
            fig.update_layout(
                yaxis_title="MWh",
                xaxis_tickformat="%d %b %Y",
                hovermode="x unified",
                legend=dict(orientation="h", y=1.1),
                margin=dict(t=20, b=20),
            )
            st.plotly_chart(fig, use_container_width=True)

            col1, col2 = st.columns(2)

            with col1:
                st.subheader("Part des énergies vertes")
                st.caption("Plus c'est élevé, plus la France utilise des énergies propres.")
                fig2 = px.area(
                    df, x="report_date", y="renewable_pct",
                    color_discrete_sequence=["#10B981"],
                    labels={"renewable_pct": "% Renouvelable", "report_date": "Date"},
                )
                fig2.add_hline(y=30, line_dash="dot", line_color="gray",
                               annotation_text="Objectif 30 %")
                fig2.update_layout(
                    xaxis_tickformat="%d %b %Y",
                    showlegend=False,
                    margin=dict(t=20, b=20),
                )
                st.plotly_chart(fig2, use_container_width=True)

            with col2:
                st.subheader("Auto-suffisance énergétique")
                st.caption(
                    "100 % = équilibre parfait. "
                    "Au-dessus = la France exporte. En-dessous = elle importe."
                )
                fig3 = px.bar(
                    df, x="report_date", y="self_sufficiency_pct",
                    color="self_sufficiency_pct",
                    color_continuous_scale=["#EF4444", "#F59E0B", "#10B981"],
                    range_color=[80, 120],
                    labels={"self_sufficiency_pct": "Auto-suffisance %", "report_date": "Date"},
                )
                fig3.add_hline(y=100, line_dash="dash", line_color="white",
                               annotation_text="100 % = équilibre")
                fig3.update_layout(
                    xaxis_tickformat="%d %b %Y",
                    coloraxis_showscale=False,
                    margin=dict(t=20, b=20),
                )
                st.plotly_chart(fig3, use_container_width=True)

            st.subheader("Tableau récapitulatif")
            summary = df[["report_date", "total_generation_mwh",
                           "total_consumption_mwh", "renewable_pct",
                           "self_sufficiency_pct"]].copy()
            summary.columns = [
                "Date", "Production (MWh)", "Consommation (MWh)",
                "Énergies vertes %", "Auto-suffisance %",
            ]
            summary["Production (MWh)"]   = summary["Production (MWh)"].map("{:,.0f}".format)
            summary["Consommation (MWh)"] = summary["Consommation (MWh)"].map("{:,.0f}".format)
            summary["Énergies vertes %"]  = summary["Énergies vertes %"].map("{:.1f} %".format)
            summary["Auto-suffisance %"]  = summary["Auto-suffisance %"].map("{:.1f} %".format)
            st.dataframe(
                summary.sort_values("Date", ascending=False),
                use_container_width=True,
                hide_index=True,
            )
