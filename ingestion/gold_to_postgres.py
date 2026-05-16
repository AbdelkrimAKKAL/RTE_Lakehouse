#!/usr/bin/env python3
"""
Charge les tables Gold (Parquet) dans PostgreSQL — schéma staging.

Stratégie : upsert par jour
  1. Lit le Parquet Gold de la date donnée
  2. Crée la table si elle n'existe pas (CREATE TABLE IF NOT EXISTS)
  3. Supprime les lignes existantes pour ce jour
  4. Insère en bulk via psycopg2 execute_values

Usage :
  python gold_to_postgres.py
  python gold_to_postgres.py --date 2024-06-15
"""
import argparse
import logging
import os
import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

sys.path.insert(0, str(Path(__file__).resolve().parent))
from config import DATA_DIR

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("gold_to_postgres")

GOLD_DIR = DATA_DIR / "gold"

GOLD_TABLES = [
    "generation_by_type_hourly",
    "consumption_hourly",
    "energy_mix_daily",
]


def get_conn():
    """Crée une connexion psycopg2 depuis les variables d'environnement."""
    conn = psycopg2.connect(
        host=os.getenv("DB_HOST", "postgres"),
        port=int(os.getenv("DB_PORT", "5432")),
        user=os.getenv("DB_USER", "rte_user"),
        password=os.getenv("DB_PASSWORD", "rte_pass"),
        dbname=os.getenv("DB_NAME", "rte_energy"),
    )
    logger.info(
        "Connexion PostgreSQL : %s@%s:%s/%s",
        os.getenv("DB_USER", "rte_user"),
        os.getenv("DB_HOST", "postgres"),
        os.getenv("DB_PORT", "5432"),
        os.getenv("DB_NAME", "rte_energy"),
    )
    return conn


def read_gold_parquet(table: str, run_date: date) -> pd.DataFrame:
    """
    Lit le Parquet Gold d'une table pour la date donnée.
    Ajoute year/month/day (encodés dans les répertoires par Spark, absents des fichiers).
    """
    partition = (
        GOLD_DIR / table
        / f"year={run_date.year}"
        / f"month={run_date.month}"
        / f"day={run_date.day}"
    )

    if not partition.exists():
        logger.warning("[%s] Partition introuvable : %s — ignoré.", table, partition)
        return pd.DataFrame()

    files = list(partition.glob("*.parquet"))
    if not files:
        logger.warning("[%s] Aucun fichier Parquet dans %s — ignoré.", table, partition)
        return pd.DataFrame()

    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)

    # Spark encode year/month/day dans les noms de répertoires (pas dans les fichiers)
    df["year"]  = run_date.year
    df["month"] = run_date.month
    df["day"]   = run_date.day

    logger.info("[%s] %d lignes lues depuis %s", table, len(df), partition)
    return df


def _pg_type(dtype) -> str:
    """Convertit un dtype pandas en type PostgreSQL."""
    s = str(dtype)
    if "int" in s:
        return "BIGINT"
    if "float" in s:
        return "DOUBLE PRECISION"
    if "datetime" in s or "timestamp" in s:
        return "TIMESTAMP"
    return "TEXT"


def load_table(conn, table: str, df: pd.DataFrame, run_date: date) -> int:
    """
    Charge un DataFrame dans staging.<table>.
    Crée la table si elle n'existe pas, supprime le jour existant, insère en bulk.
    """
    if df.empty:
        return 0

    schema = "staging"
    full_table = f"{schema}.{table}"

    with conn.cursor() as cur:
        # Crée la table si elle n'existe pas
        col_defs = ", ".join(f'"{c}" {_pg_type(df[c].dtype)}' for c in df.columns)
        cur.execute(f"CREATE TABLE IF NOT EXISTS {full_table} ({col_defs})")

        # Supprime le jour existant (idempotent)
        cur.execute(
            f"DELETE FROM {full_table} WHERE year = %s AND month = %s AND day = %s",
            (run_date.year, run_date.month, run_date.day),
        )

        # Conversion des timestamps Spark (Timestamp) → Python datetime pour psycopg2
        df = df.copy()
        for col in df.select_dtypes(include=["datetime64[ns]", "datetime64[ns, UTC]"]).columns:
            df[col] = df[col].dt.to_pydatetime()

        # Insertion en bulk
        cols = ", ".join(f'"{c}"' for c in df.columns)
        rows = [tuple(row) for row in df.itertuples(index=False, name=None)]
        execute_values(
            cur,
            f"INSERT INTO {full_table} ({cols}) VALUES %s",
            rows,
            page_size=500,
        )

    conn.commit()
    logger.info("[%s] %d lignes → %s", table, len(df), full_table)
    return len(df)


def run(run_date: date) -> None:
    conn       = get_conn()
    total_rows = 0

    logger.info("Gold → PostgreSQL — %s", run_date)

    try:
        for table in GOLD_TABLES:
            df = read_gold_parquet(table, run_date)
            n  = load_table(conn, table, df, run_date)
            total_rows += n
    finally:
        conn.close()

    logger.info("✓ Chargement terminé : %d lignes insérées au total", total_rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Gold Parquet → PostgreSQL staging")
    parser.add_argument(
        "--date",
        type=date.fromisoformat,
        default=date.today() - timedelta(days=1),
        metavar="YYYY-MM-DD",
    )
    args = parser.parse_args()
    run(run_date=args.date)
