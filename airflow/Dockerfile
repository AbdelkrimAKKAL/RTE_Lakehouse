# ============================================================
#  Image Airflow personnalisée
#  Base  : apache/airflow:2.9.1-python3.11
#  Ajout : Java 17 (requis par SparkSubmitOperator)
#          Providers Spark + dbt + utilitaires data
# ============================================================

FROM apache/airflow:2.9.1-python3.11

# Installation Java (nécessaire pour spark-submit depuis Airflow)
USER root
RUN apt-get update && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Variable JAVA_HOME pour que Spark la trouve
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow

# Dépendances Python installées via le fichier requirements
COPY requirements.txt /tmp/airflow-requirements.txt
RUN pip install --no-cache-dir -r /tmp/airflow-requirements.txt
