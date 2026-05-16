#!/usr/bin/env python3
"""
Ingestion API RTE eco2mix vers la couche Bronze (Parquet partitionné).

Usage :
  python ingest.py                        # données réelles, date = hier
  python ingest.py --date 2024-06-15      # date spécifique
  python ingest.py --mock                 # données synthétiques (sans credentials)
"""
import argparse
import logging
import random
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))

from config import (
    CLIENT_ID, CLIENT_SECRET,
    CONSUMPTION_URL, GENERATION_URL,
    DATA_DIR,
)
from bronze_writer import write_parquet
from rte_client import RTEClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("ingest")

BRONZE_DIR = DATA_DIR / "bronze"


def parse_generation(raw: dict, ingested_at: str) -> pd.DataFrame:
    """Réponse API actual_generations_per_production_type → DataFrame Bronze."""
    records = []
    for prod in raw.get("actual_generations_per_production_type", []):
        for v in prod.get("values", []):
            records.append({
                "production_type": prod["production_type"],
                "start_date":      v["start_date"],
                "end_date":        v["end_date"],
                "value_mw":        v.get("value"),
                "ingested_at":     ingested_at,
            })
    return pd.DataFrame(records)


def parse_consumption(raw: dict, ingested_at: str) -> pd.DataFrame:
    """Réponse API short_term (consommation nationale) → DataFrame Bronze."""
    records = []
    for item in raw.get("short_term", []):
        for v in item.get("values", []):
            records.append({
                "type":        item.get("type", "UNKNOWN"),
                "start_date":  v["start_date"],
                "end_date":    v["end_date"],
                "value_mw":    v.get("value"),
                "ingested_at": ingested_at,
            })
    return pd.DataFrame(records)


def generate_mock_data(run_date: date) -> dict[str, pd.DataFrame]:
    """Génère 48 points (30 min) de données synthétiques pour la date donnée."""
    ingested_at = datetime.now(timezone.utc).replace(microsecond=0).isoformat()
    start = datetime(run_date.year, run_date.month, run_date.day, 0, 0, tzinfo=timezone.utc)

    slots = [
        (start + timedelta(minutes=30 * i), start + timedelta(minutes=30 * (i + 1)))
        for i in range(48)
    ]

    PROD_RANGES = {
        "NUCLEAR":       (38_000, 63_000),
        "WIND_ONSHORE":  (2_000,   8_000),
        "WIND_OFFSHORE": (0,       1_500),
        "SOLAR":         (0,      10_000),
        "HYDRAULIC":     (5_000,  15_000),
        "GAS":           (1_000,   8_000),
        "COAL":          (0,       3_000),
        "BIOENERGY":     (500,     2_000),
    }
    gen_rows = []
    for ptype, (lo, hi) in PROD_RANGES.items():
        for s, e in slots:
            val = random.randint(lo, hi)
            if ptype in ("SOLAR", "WIND_OFFSHORE") and (s.hour < 6 or s.hour > 20):
                val = 0
            gen_rows.append({
                "production_type": ptype,
                "start_date":      s.isoformat(),
                "end_date":        e.isoformat(),
                "value_mw":        val,
                "ingested_at":     ingested_at,
            })

    conso_rows = []
    for s, e in slots:
        hour  = s.hour
        base  = 40_000
        extra = 20_000 if 7 <= hour <= 22 else 5_000
        conso_rows.append({
            "type":        "REALISED",
            "start_date":  s.isoformat(),
            "end_date":    e.isoformat(),
            "value_mw":    base + random.randint(0, extra),
            "ingested_at": ingested_at,
        })

    return {
        "generation":  pd.DataFrame(gen_rows),
        "consumption": pd.DataFrame(conso_rows),
    }


def fetch_real_data(run_date: date) -> dict[str, pd.DataFrame]:
    """Appelle les endpoints RTE et retourne les DataFrames bruts."""
    client      = RTEClient(CLIENT_ID, CLIENT_SECRET)
    ingested_at = datetime.now(timezone.utc).replace(microsecond=0).isoformat()

    # L'API exige une période minimale de 24h
    next_day = run_date + timedelta(days=1)
    params = {
        "start_date": f"{run_date}T00:00:00+02:00",
        "end_date":   f"{next_day}T00:00:00+02:00",
    }

    logger.info("Fetching generation  [%s] …", run_date)
    gen_df   = parse_generation(client.get(GENERATION_URL, params), ingested_at)

    logger.info("Fetching consumption [%s] …", run_date)
    conso_df = parse_consumption(client.get(CONSUMPTION_URL, params), ingested_at)

    return {"generation": gen_df, "consumption": conso_df}


def run(run_date: Optional[date] = None, mock: bool = False) -> dict[str, Path]:
    """Orchestre l'ingestion complète pour une date donnée."""
    if run_date is None:
        run_date = date.today() - timedelta(days=1)

    logger.info("Ingestion Bronze — %s [mock=%s]", run_date, mock)

    if mock:
        datasets = generate_mock_data(run_date)
    else:
        if not CLIENT_ID or not CLIENT_SECRET:
            logger.error(
                "Variables RTE_CLIENT_ID et RTE_CLIENT_SECRET non définies."
            )
            sys.exit(1)
        datasets = fetch_real_data(run_date)

    written_paths: dict[str, Path] = {}
    for name, df in datasets.items():
        path = write_parquet(df, BRONZE_DIR, name, run_date)
        if path:
            written_paths[name] = path

    logger.info("Ingestion terminée : %d dataset(s) écrits", len(written_paths))
    return written_paths


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingestion API RTE eco2mix → Bronze (Parquet)")
    parser.add_argument(
        "--date",
        type=date.fromisoformat,
        default=date.today() - timedelta(days=1),
        metavar="YYYY-MM-DD",
    )
    parser.add_argument("--mock", action="store_true")
    args = parser.parse_args()
    run(run_date=args.date, mock=args.mock)
