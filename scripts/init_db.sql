-- init_db.sql — exécuté par PostgreSQL au premier démarrage
-- Crée la base applicative rte_energy séparée de la base Airflow

-- Base de données pour la couche Gold (Spark → dbt → Streamlit)
CREATE DATABASE rte_energy;

-- Utilisateur dédié à l'application (Streamlit + dbt)
CREATE USER rte_user WITH PASSWORD 'rte_pass';
GRANT ALL PRIVILEGES ON DATABASE rte_energy TO rte_user;

-- Connexion à rte_energy pour créer les schémas
\connect rte_energy

-- staging : tables brutes importées depuis Spark Gold (COPY ou INSERT)
CREATE SCHEMA IF NOT EXISTS staging;

-- marts  : modèles dbt finaux exposés au dashboard
CREATE SCHEMA IF NOT EXISTS marts;

-- Droits complets sur les schémas pour rte_user
GRANT ALL ON SCHEMA staging, marts TO rte_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA staging GRANT ALL ON TABLES TO rte_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA marts   GRANT ALL ON TABLES TO rte_user;
