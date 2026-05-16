#!/usr/bin/env python3
"""
PySpark : Bronze → Silver

Transformations appliquées :
  - Parsing ISO8601 → TimestampType
  - Typage strict : value_mw → IntegerType
  - Déduplication sur les clés métier
  - Partitionnement Hive-style par year/month/day
"""
import argparse
import logging
import sys
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

sys.path.insert(0, "/opt/spark/jobs")
sys.path.insert(0, "/opt/airflow/spark")

from utils import bronze_path, get_spark, log_stats, silver_path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("bronze_to_silver")


SCHEMA_GENERATION = StructType([
    StructField("production_type", StringType(), nullable=False),
    StructField("start_date",      StringType(), nullable=False),
    StructField("end_date",        StringType(), nullable=True),
    StructField("value_mw",        StringType(), nullable=True),
    StructField("ingested_at",     StringType(), nullable=True),
])

SCHEMA_CONSUMPTION = StructType([
    StructField("type",        StringType(), nullable=True),
    StructField("start_date",  StringType(), nullable=False),
    StructField("end_date",    StringType(), nullable=True),
    StructField("value_mw",    StringType(), nullable=True),
    StructField("ingested_at", StringType(), nullable=True),
])


def _parse_timestamps(df: DataFrame) -> DataFrame:
    return (
        df
        .withColumn("start_ts", F.to_timestamp(F.col("start_date"), "yyyy-MM-dd'T'HH:mm:ssXXX"))
        .withColumn("end_ts",   F.to_timestamp(F.col("end_date"),   "yyyy-MM-dd'T'HH:mm:ssXXX"))
        .drop("start_date", "end_date")
    )


def _add_partition_cols(df: DataFrame) -> DataFrame:
    return (
        df
        .withColumn("year",  F.year(F.col("start_ts")))
        .withColumn("month", F.month(F.col("start_ts")))
        .withColumn("day",   F.dayofmonth(F.col("start_ts")))
    )


def _cast_value(df: DataFrame) -> DataFrame:
    return df.withColumn("value_mw", F.col("value_mw").cast(IntegerType()))


def _parse_ingested_at(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "ingested_at",
        F.to_timestamp(F.col("ingested_at"), "yyyy-MM-dd'T'HH:mm:ssXXX"),
    )


def _quality_report(df_before: DataFrame, df_after: DataFrame, label: str) -> None:
    n_before = df_before.count()
    n_after  = df_after.count()
    n_null   = df_after.filter(F.col("value_mw").isNull()).count()
    logger.info(
        "[QA/%s] avant=%d | après=%d | supprimées=%d | nulls_value_mw=%d",
        label, n_before, n_after, n_before - n_after, n_null,
    )


def transform_generation(spark: SparkSession, run_date: date) -> DataFrame:
    """Bronze generation → Silver generation. Clé métier : (production_type, start_ts)."""
    path = bronze_path("generation", run_date)
    logger.info("Lecture Bronze generation : %s", path)

    raw = spark.read.schema(SCHEMA_GENERATION).parquet(path)
    raw.cache()
    log_stats(raw, "generation/bronze")

    silver = _parse_timestamps(raw)
    silver = _cast_value(silver)
    silver = _parse_ingested_at(silver)
    silver = (
        silver
        .filter(F.col("start_ts").isNotNull())
        .dropDuplicates(subset=["production_type", "start_ts"])
        .withColumn("production_type", F.upper(F.trim(F.col("production_type"))))
    )
    silver = _add_partition_cols(silver)
    silver = silver.select(
        "production_type", "start_ts", "end_ts", "value_mw", "ingested_at",
        "year", "month", "day",
    )

    silver.cache()
    _quality_report(raw, silver, "generation")
    raw.unpersist()
    return silver


def transform_consumption(spark: SparkSession, run_date: date) -> DataFrame:
    """Bronze consumption → Silver consumption. Clé métier : (type, start_ts)."""
    path = bronze_path("consumption", run_date)
    logger.info("Lecture Bronze consumption : %s", path)

    raw = spark.read.schema(SCHEMA_CONSUMPTION).parquet(path)
    raw.cache()
    log_stats(raw, "consumption/bronze")

    silver = _parse_timestamps(raw)
    silver = _cast_value(silver)
    silver = _parse_ingested_at(silver)
    silver = (
        silver
        .filter(F.col("start_ts").isNotNull())
        .dropDuplicates(subset=["type", "start_ts"])
        .withColumn("type", F.upper(F.trim(F.col("type"))))
    )
    silver = _add_partition_cols(silver)
    silver = silver.select(
        "type", "start_ts", "end_ts", "value_mw", "ingested_at",
        "year", "month", "day",
    )

    silver.cache()
    _quality_report(raw, silver, "consumption")
    raw.unpersist()
    return silver


def write_silver(df: DataFrame, dataset: str, run_date: date) -> None:
    """Écrit un DataFrame en Parquet Silver, partitionné par year/month/day."""
    out_path = silver_path(dataset)

    df_day = df.filter(
        (F.col("year")  == run_date.year)
        & (F.col("month") == run_date.month)
        & (F.col("day")   == run_date.day)
    )

    row_count = df_day.count()

    (
        df_day
        .repartition(4)
        .write
        .mode("overwrite")
        .partitionBy("year", "month", "day")
        .option("compression", "snappy")
        .parquet(out_path)
    )

    logger.info(
        "[Silver/%s] %d lignes → %s",
        dataset, row_count, out_path,
    )


def run(run_date: date, master: str = "spark://spark-master:7077") -> None:
    spark = get_spark("bronze_to_silver", master=master)

    try:
        logger.info("Bronze → Silver — %s", run_date)

        for dataset, transform_fn in [
            ("generation",  transform_generation),
            ("consumption", transform_consumption),
        ]:
            df_silver = transform_fn(spark, run_date)
            write_silver(df_silver, dataset, run_date)
            df_silver.unpersist()

        logger.info("Bronze → Silver terminé pour %s", run_date)

    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="PySpark : Bronze → Silver")
    parser.add_argument("--date", type=date.fromisoformat,
                        default=date.today() - timedelta(days=1), metavar="YYYY-MM-DD")
    parser.add_argument("--master", default="spark://spark-master:7077")
    args = parser.parse_args()
    run(run_date=args.date, master=args.master)
