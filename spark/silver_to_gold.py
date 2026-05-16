#!/usr/bin/env python3
"""
PySpark : Silver → Gold

Tables produites :
  - generation_by_type_hourly  : production agrégée à l'heure par filière
  - consumption_hourly         : consommation nationale horaire
  - energy_mix_daily           : mix énergétique journalier avec % par filière
"""
import argparse
import logging
import sys
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.insert(0, "/opt/spark/jobs")
sys.path.insert(0, "/opt/airflow/spark")

from utils import get_spark, gold_path, log_stats, silver_path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("silver_to_gold")

SLOT_HOURS = 0.5  # durée d'un slot eco2mix en heures (30 min)


def read_silver(spark: SparkSession, dataset: str, run_date: date) -> DataFrame:
    """Lit le Silver en filtrant sur la partition du jour (partition pruning)."""
    df = (
        spark.read
        .parquet(silver_path(dataset))
        .filter(
            (F.col("year")  == run_date.year)
            & (F.col("month") == run_date.month)
            & (F.col("day")   == run_date.day)
        )
    )
    log_stats(df, f"silver/{dataset}")
    return df


def build_generation_hourly(spark: SparkSession, run_date: date) -> DataFrame:
    """Production Silver agrégée à l'heure par filière."""
    df = read_silver(spark, "generation", run_date)

    gold = (
        df
        .withColumn("hour_ts", F.date_trunc("hour", F.col("start_ts")))
        .groupBy("production_type", "hour_ts", "year", "month", "day")
        .agg(
            F.round(F.avg("value_mw"), 1).alias("avg_mw"),
            F.round(F.sum(F.col("value_mw") * SLOT_HOURS), 1).alias("total_mwh"),
            F.count("*").alias("slot_count"),
        )
        .withColumn("hour", F.hour(F.col("hour_ts")))
        .orderBy("production_type", "hour_ts")
    )

    log_stats(gold, "gold/generation_by_type_hourly")
    return gold


def build_consumption_hourly(spark: SparkSession, run_date: date) -> DataFrame:
    """Consommation Silver agrégée à l'heure (type REALISED uniquement)."""
    df = (
        read_silver(spark, "consumption", run_date)
        .filter(F.col("type") == "REALISED")
    )

    gold = (
        df
        .withColumn("hour_ts", F.date_trunc("hour", F.col("start_ts")))
        .groupBy("hour_ts", "year", "month", "day")
        .agg(
            F.round(F.avg("value_mw"), 1).alias("avg_mw"),
            F.min("value_mw").alias("min_mw"),
            F.max("value_mw").alias("max_mw"),
            F.round(F.sum(F.col("value_mw") * SLOT_HOURS), 1).alias("total_mwh"),
        )
        .withColumn("hour", F.hour(F.col("hour_ts")))
        .orderBy("hour_ts")
    )

    log_stats(gold, "gold/consumption_hourly")
    return gold


def build_energy_mix_daily(spark: SparkSession, run_date: date) -> DataFrame:
    """Mix énergétique journalier avec % par filière (Window Function)."""
    df = read_silver(spark, "generation", run_date)

    daily_by_type = (
        df
        .groupBy("production_type", "year", "month", "day")
        .agg(
            F.round(F.sum(F.col("value_mw") * SLOT_HOURS), 1).alias("total_mwh"),
            F.round(F.avg("value_mw"), 1).alias("avg_mw"),
            F.max("value_mw").alias("peak_mw"),
        )
    )

    window_day = Window.partitionBy("year", "month", "day")

    gold = (
        daily_by_type
        .withColumn("day_total_mwh", F.sum("total_mwh").over(window_day))
        .withColumn("pct_of_total",  F.round(F.col("total_mwh") / F.col("day_total_mwh") * 100, 2))
        .orderBy("production_type")
    )

    log_stats(gold, "gold/energy_mix_daily")
    return gold


def write_gold(df: DataFrame, table: str, run_date: date) -> None:
    """Écrit une table Gold en Parquet, partitionnée par year/month/day."""
    out_path = gold_path(table)

    (
        df
        .repartition(2)
        .write
        .mode("overwrite")
        .partitionBy("year", "month", "day")
        .option("compression", "snappy")
        .parquet(out_path)
    )

    logger.info("[Gold/%s] → %s", table, out_path)


GOLD_TABLES = [
    ("generation_by_type_hourly", build_generation_hourly),
    ("consumption_hourly",        build_consumption_hourly),
    ("energy_mix_daily",          build_energy_mix_daily),
]


def run(run_date: date, master: str = "spark://spark-master:7077") -> None:
    spark = get_spark("silver_to_gold", master=master)

    try:
        logger.info("Silver → Gold — %s", run_date)

        for table_name, build_fn in GOLD_TABLES:
            df_gold = build_fn(spark, run_date)
            write_gold(df_gold, table_name, run_date)

        logger.info("Silver → Gold terminé pour %s", run_date)

    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="PySpark : Silver → Gold")
    parser.add_argument("--date", type=date.fromisoformat,
                        default=date.today() - timedelta(days=1), metavar="YYYY-MM-DD")
    parser.add_argument("--master", default="spark://spark-master:7077")
    args = parser.parse_args()
    run(run_date=args.date, master=args.master)
