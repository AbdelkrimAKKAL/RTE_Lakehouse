"""
Écriture de la couche Bronze.

Convention de partitionnement :
  data/bronze/<dataset>/year=YYYY/month=MM/day=DD/data.parquet

Exemples :
  data/bronze/generation/year=2024/month=01/day=15/data.parquet
  data/bronze/consumption/year=2024/month=01/day=15/data.parquet
  data/bronze/exchanges/year=2024/month=01/day=15/data.parquet

Principes Bronze :
  - Données brutes : aucune transformation de valeur, types larges (str/float)
  - Ajout de `ingested_at` pour traçabilité
  - Compression Snappy (bon compromis taille/vitesse pour Spark)
  - Écrase le fichier si on rejoue l'ingestion du même jour (idempotent)
"""
import logging
from datetime import date
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)


def write_parquet(
    df: pd.DataFrame,
    bronze_dir: Path,
    dataset: str,
    run_date: date,
) -> Path:
    """
    Écrit un DataFrame en Parquet dans la partition Bronze correspondant à run_date.

    Args:
        df:         DataFrame à écrire.
        bronze_dir: Chemin vers data/bronze/.
        dataset:    Nom du dataset ('generation', 'consumption', 'exchanges').
        run_date:   Date des données (détermine la partition).

    Returns:
        Chemin du fichier Parquet créé.
    """
    if df.empty:
        logger.warning("[%s] DataFrame vide — rien à écrire.", dataset)
        return None

    # Bronze convention: all values stored as strings, nulls preserved
    df = df.astype(str).replace({"nan": None, "None": None, "<NA>": None})

    partition_path = (
        bronze_dir
        / dataset
        / f"year={run_date.year}"
        / f"month={run_date.month:02d}"
        / f"day={run_date.day:02d}"
    )
    partition_path.mkdir(parents=True, exist_ok=True)

    output_file = partition_path / "data.parquet"

    df.to_parquet(
        output_file,
        index=False,
        engine="pyarrow",
        compression="snappy",
    )

    size_kb = output_file.stat().st_size // 1024
    logger.info(
        "[Bronze/%s] %d lignes → %s (%d Ko)",
        dataset, len(df), output_file, size_kb,
    )
    return output_file
