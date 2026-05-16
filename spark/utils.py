"""
Utilitaires partagés entre les jobs Spark.
"""
import logging
import os
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

# DATA_ROOT est configurable via variable d'environnement :
#   - Dans le container Airflow  : SPARK_DATA_ROOT=/opt/airflow/data
#   - Dans le container Spark    : /opt/spark/data (défaut)
DATA_ROOT = Path(os.getenv("SPARK_DATA_ROOT", "/opt/spark/data"))
BRONZE    = DATA_ROOT / "bronze"
SILVER    = DATA_ROOT / "silver"
GOLD      = DATA_ROOT / "gold"


def get_spark(app_name: str, master: str = "spark://spark-master:7077") -> SparkSession:
    """
    Crée (ou récupère) une SparkSession configurée pour le Lakehouse.

    Args:
        app_name: Nom affiché dans le Spark UI.
        master:   URL du master. Utilise 'local[*]' pour les tests hors Docker.
    """
    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        # Serializer Kryo — plus rapide que Java pour les DataFrames
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        # Nombre de partitions après un shuffle (48 = un par slot 30 min)
        .config("spark.sql.shuffle.partitions", "48")
        # Optimisation : lit les métadonnées Parquet sans scanner les données
        .config("spark.sql.parquet.filterPushdown", "true")
        # Fuseau horaire de référence (données RTE en heure de Paris)
        .config("spark.sql.session.timeZone", "Europe/Paris")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    logger.info("SparkSession démarrée — master: %s, app: %s", master, app_name)
    return spark


def bronze_path(dataset: str, run_date: date) -> str:
    """Chemin Parquet Bronze pour un dataset et une date."""
    return str(
        BRONZE / dataset
        / f"year={run_date.year}"
        / f"month={run_date.month:02d}"
        / f"day={run_date.day:02d}"
        / "data.parquet"
    )


def silver_path(dataset: str) -> str:
    """Chemin racine Silver pour un dataset (partitionnement géré par Spark)."""
    return str(SILVER / dataset)


def gold_path(table: str) -> str:
    """Chemin racine Gold pour une table agrégée."""
    return str(GOLD / table)


def log_stats(df, label: str) -> int:
    """Affiche le nombre de lignes et le schéma — utile pour le débogage."""
    n = df.count()
    logger.info("[%s] %d lignes | colonnes: %s", label, n, df.columns)
    return n
