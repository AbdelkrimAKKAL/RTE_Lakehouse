"""
DAG Airflow — Pipeline RTE Lakehouse (quotidien à 6h UTC)

ingest_rte → spark_bronze_to_silver → spark_silver_to_gold
          → load_gold_to_postgres → dbt_run → dbt_test → notify_success
"""
import logging
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

logger = logging.getLogger(__name__)

INGESTION_SCRIPT  = "/opt/airflow/ingestion/ingest.py"
GOLD_TO_PG_SCRIPT = "/opt/airflow/ingestion/gold_to_postgres.py"
SPARK_B2S         = "/opt/airflow/spark/bronze_to_silver.py"
SPARK_S2G         = "/opt/airflow/spark/silver_to_gold.py"
DBT_PROJECT_DIR   = "/opt/airflow/dbt"


def on_failure(context: dict) -> None:
    ti   = context["task_instance"]
    dag  = context["dag"]
    date = context["ds"]
    logger.error(
        "ECHEC PIPELINE — DAG: %s | Tâche: %s | Date: %s | Logs: %s",
        dag.dag_id, ti.task_id, date, ti.log_url,
    )


def on_success_pipeline(**context) -> None:
    date = context["ds"]
    logger.info(
        "Pipeline terminé avec succès — Date: %s | Tables: generation_by_type_hourly, consumption_hourly, energy_mix_daily",
        date,
    )


default_args = {
    "owner":               "rte-lakehouse",
    "depends_on_past":     False,
    "start_date":          days_ago(1),
    "email_on_failure":    False,
    "email_on_retry":      False,
    "retries":             2,
    "retry_delay":         timedelta(minutes=5),
    "on_failure_callback": on_failure,
}

with DAG(
    dag_id="rte_lakehouse_daily",
    description="Pipeline RTE eco2mix : ingest → bronze → silver → gold → dbt",
    default_args=default_args,
    schedule_interval="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["rte", "lakehouse", "medallion", "data-engineering"],
) as dag:

    ingest_rte = BashOperator(
        task_id="ingest_rte",
        bash_command=f"python {INGESTION_SCRIPT} --date {{{{ ds }}}} ",
        doc_md="Appelle l'API RTE eco2mix et écrit les données brutes en Parquet Bronze.",
    )

    spark_bronze_to_silver = BashOperator(
        task_id="spark_bronze_to_silver",
        bash_command=f"python {SPARK_B2S} --date {{{{ ds }}}} --master local[2]",
        doc_md="Nettoyage, typage et partitionnement Bronze → Silver.",
    )

    spark_silver_to_gold = BashOperator(
        task_id="spark_silver_to_gold",
        bash_command=f"python {SPARK_S2G} --date {{{{ ds }}}} --master local[2]",
        doc_md="Agrégations métier Silver → tables Gold.",
    )

    load_gold_to_postgres = BashOperator(
        task_id="load_gold_to_postgres",
        bash_command=f"python {GOLD_TO_PG_SCRIPT} --date {{{{ ds }}}}",
        doc_md="Lit les Parquet Gold et les charge dans PostgreSQL (schéma staging).",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt run --profiles-dir {DBT_PROJECT_DIR} --target prod "
            "--vars '{\"execution_date\": \"{{ ds }}\"}'"
        ),
        doc_md="Exécute les modèles dbt (staging → marts) sur PostgreSQL.",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_PROJECT_DIR} && "
            f"dbt test --profiles-dir {DBT_PROJECT_DIR} --target prod"
        ),
        doc_md="Tests dbt : not_null, unique, accepted_values sur les marts.",
    )

    notify_success = PythonOperator(
        task_id="notify_success",
        python_callable=on_success_pipeline,
        doc_md="Confirmation que le pipeline complet s'est exécuté avec succès.",
    )

    (
        ingest_rte
        >> spark_bronze_to_silver
        >> spark_silver_to_gold
        >> load_gold_to_postgres
        >> dbt_run
        >> dbt_test
        >> notify_success
    )
