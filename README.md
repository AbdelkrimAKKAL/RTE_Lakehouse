# RTE Lakehouse — Pipeline Énergie France

Pipeline de données sur l'électricité française (API RTE Open Data), construit en architecture Medallion Bronze -> Silver -> Gold, entièrement containerisé avec Docker.

Données sources : production par filière (nucléaire, solaire, éolien, hydraulique…) et consommation nationale, récupérées quotidiennement via l'API officielle RTE.

---

## Architecture

```
┌──────────────────────────────────────────┐
│           API RTE Open Data              │
│    Actual Generation · Consumption       │
└─────────────────┬────────────────────────┘
                  │  Python + OAuth2
                  ▼
┌──────────────────────────────────────────┐
│  BRONZE  — Parquet brut                  │
│  data/bronze/  partitionné year/month/day│
└─────────────────┬────────────────────────┘
                  │  PySpark — typage, déduplication
                  ▼
┌──────────────────────────────────────────┐
│  SILVER  — Parquet nettoyé               │
│  data/silver/  schéma stable, timestamps │
└─────────────────┬────────────────────────┘
                  │  PySpark — agrégations, window functions
                  ▼
┌──────────────────────────────────────────┐
│  GOLD  — Parquet agrégé                  │
│  generation_by_type_hourly               │
│  consumption_hourly · energy_mix_daily   │
└─────────────────┬────────────────────────┘
                  │  psycopg2 bulk insert
                  ▼
┌──────────────────────────────────────────┐
│  PostgreSQL — schéma staging             │
└─────────────────┬────────────────────────┘
                  │  dbt run + dbt test (27 tests)
                  ▼
┌──────────────────────────────────────────┐
│  PostgreSQL — schéma marts               │
│  mart_daily_energy_summary               │
│  mart_renewable_trends                   │
└─────────────────┬────────────────────────┘
                  │  SQLAlchemy + Plotly
                  ▼
┌──────────────────────────────────────────┐
│  Streamlit — localhost:8501              │
│  Vue d'ensemble · Mix énergétique        │
│  Tendances                               │
└──────────────────────────────────────────┘
```

### DAG Airflow (quotidien à 6h UTC)

```
ingest_rte
    └── spark_bronze_to_silver
            └── spark_silver_to_gold
                    └── load_gold_to_postgres
                            └── dbt_run
                                    └── dbt_test
                                            └── notify_success
```

---

## Stack technique

| Composant       | Technologie                 | Version |
|-----------------|-----------------------------|---------|
| Ingestion       | Python + requests (OAuth2)  | 3.11    |
| Stockage brut   | Parquet (Snappy) partitionné | —      |
| Transformation  | PySpark                     | 3.5     |
| Orchestration   | Apache Airflow              | 2.9.1   |
| Base de données | PostgreSQL                  | 15      |
| Modélisation    | dbt-core + dbt-postgres     | 1.8     |
| Dashboard       | Streamlit + Plotly          | 1.35    |
| Infrastructure  | Docker Compose              | —       |

---

## Lancer le projet

### Prérequis

- Docker Desktop installé et démarré
- 6 Go de RAM disponibles
- Ports libres : 5432, 7077, 8080, 8081, 8501

### 1. Configurer les credentials RTE

Créer un compte sur https://data.rte-france.com, créer une application et s'abonner aux APIs :
- Actual Generation
- Consumption

Renseigner les credentials dans le fichier `.env` :

```
RTE_CLIENT_ID=ton_client_id
RTE_CLIENT_SECRET=ton_client_secret
```

### 2. Démarrer les services

```bash
docker-compose up --build -d
```

Premier démarrage : 5 à 10 minutes (build des images).

Vérification :

```bash
docker-compose ps
# Tous les services doivent être "Up" ou "healthy"
```

### 3. Interfaces disponibles

| Service    | URL                    | Identifiants        |
|------------|------------------------|---------------------|
| Airflow    | http://localhost:8081  | airflow / airflow   |
| Spark UI   | http://localhost:8080  | —                   |
| Streamlit  | http://localhost:8501  | —                   |
| PostgreSQL | localhost:5432         | rte_user / rte_pass |

### 4. Déclencher le pipeline

1. Ouvrir http://localhost:8081
2. Activer le DAG `rte_lakehouse_daily`
3. Cliquer sur Trigger DAG

Le pipeline récupère les données de J-1, les transforme et les charge dans PostgreSQL. Le dashboard Streamlit se met à jour automatiquement.

### 5. Arrêter les services

```bash
# Arrêt simple (conserve les données)
docker-compose down

# Arrêt et suppression des données
docker-compose down -v
```

---

## Structure du projet

```
.
├── docker-compose.yml
├── .env
│
├── airflow/
│   ├── Dockerfile
│   └── requirements.txt
│
├── dags/
│   └── rte_lakehouse_dag.py        DAG quotidien, 7 tâches chaînées
│
├── ingestion/
│   ├── config.py                   URLs API et chemins
│   ├── rte_client.py               Client OAuth2 avec retry
│   ├── bronze_writer.py            Écriture Parquet Bronze
│   ├── ingest.py                   Script principal d'ingestion
│   └── gold_to_postgres.py         Chargement Gold vers PostgreSQL
│
├── spark/
│   ├── utils.py                    SparkSession et helpers
│   ├── bronze_to_silver.py         Nettoyage, typage, déduplication
│   └── silver_to_gold.py           Agrégations et tables Gold
│
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── macros/
│   │   └── generate_schema_name.sql
│   └── models/
│       ├── staging/
│       │   ├── stg_generation_hourly.sql
│       │   ├── stg_consumption_hourly.sql
│       │   ├── stg_energy_mix_daily.sql
│       │   ├── _sources.yml
│       │   └── _stg_models.yml
│       └── marts/
│           ├── mart_daily_energy_summary.sql
│           ├── mart_renewable_trends.sql
│           └── _mart_models.yml
│
├── dashboard/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── db.py                       Requêtes PostgreSQL avec cache
│   └── app.py                      Dashboard 3 onglets
│
└── scripts/
    └── init_db.sql                 Initialisation PostgreSQL
```

---

## Compétences démontrées

**Architecture de données**
- Architecture Medallion (Bronze / Silver / Gold) avec séparation claire des responsabilités
- Partitionnement Hive-style des fichiers Parquet (year=/month=/day=)

**PySpark**
- Parsing de timestamps ISO8601 avec timezone
- Window functions pour les agrégations glissantes
- Repartitionnement et écriture partitionnée

**Apache Airflow**
- DAG quotidien avec 7 tâches chaînées
- Gestion des erreurs via `on_failure_callback`
- Templating Jinja (`{{ ds }}`) pour les dates d'exécution

**dbt**
- Séparation staging (vues) / marts (tables matérialisées)
- 27 tests automatisés (not_null, unique, accepted_values)

**Infrastructure**
- Docker Compose avec 6 services (Airflow, Spark, PostgreSQL, Streamlit)
- Variables d'environnement pour la configuration
- Healthchecks sur les services critiques
