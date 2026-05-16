"""
Connexion PostgreSQL et requêtes pour le dashboard Streamlit.
"""
import os

import pandas as pd
import streamlit as st
from sqlalchemy import create_engine, text


@st.cache_resource
def get_engine():
    url = (
        f"postgresql+psycopg2://"
        f"{os.getenv('DB_USER', 'rte_user')}:"
        f"{os.getenv('DB_PASSWORD', 'rte_pass')}@"
        f"{os.getenv('DB_HOST', 'postgres')}:"
        f"{os.getenv('DB_PORT', '5432')}/"
        f"{os.getenv('DB_NAME', 'rte_energy')}"
    )
    return create_engine(url, pool_pre_ping=True, pool_size=3)


def _query(sql: str, params: dict | None = None) -> pd.DataFrame:
    with get_engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params=params)


@st.cache_data(ttl=300)
def get_latest_summary() -> pd.DataFrame:
    """Dernier jour disponible avec tous les KPIs."""
    return _query("""
        SELECT *
        FROM   marts.mart_daily_energy_summary
        ORDER  BY report_date DESC
        LIMIT  1
    """)


@st.cache_data(ttl=300)
def get_daily_trend(days: int = 30) -> pd.DataFrame:
    """Production et consommation sur les N derniers jours."""
    return _query("""
        SELECT
            report_date,
            total_generation_mwh,
            total_consumption_mwh,
            renewable_pct,
            self_sufficiency_pct
        FROM   marts.mart_daily_energy_summary
        ORDER  BY report_date DESC
        LIMIT  :days
    """, {"days": days})


@st.cache_data(ttl=300)
def get_hourly_generation(year: int, month: int, day: int) -> pd.DataFrame:
    """Production heure par heure pour un jour donné."""
    return _query("""
        SELECT
            hour_ts,
            production_type_label,
            energy_category,
            avg_mw,
            total_mwh
        FROM   staging.stg_generation_hourly
        WHERE  year = :y AND month = :m AND day = :d
        ORDER  BY hour_ts, production_type_label
    """, {"y": year, "m": month, "d": day})


@st.cache_data(ttl=300)
def get_hourly_consumption(year: int, month: int, day: int) -> pd.DataFrame:
    """Consommation heure par heure pour un jour donné."""
    return _query("""
        SELECT hour_ts, avg_mw, total_mwh
        FROM   staging.stg_consumption_hourly
        WHERE  year = :y AND month = :m AND day = :d
        ORDER  BY hour_ts
    """, {"y": year, "m": month, "d": day})


@st.cache_data(ttl=300)
def get_daily_mix(year: int, month: int, day: int) -> pd.DataFrame:
    """Part de chaque filière dans la production d'un jour."""
    return _query("""
        SELECT
            production_type_label,
            energy_category,
            total_mwh,
            pct_of_total
        FROM   staging.stg_energy_mix_daily
        WHERE  year = :y AND month = :m AND day = :d
        ORDER  BY total_mwh DESC
    """, {"y": year, "m": month, "d": day})


@st.cache_data(ttl=300)
def get_available_dates() -> pd.DataFrame:
    """Liste des dates disponibles."""
    return _query("""
        SELECT DISTINCT report_date
        FROM   marts.mart_daily_energy_summary
        ORDER  BY report_date DESC
    """)
