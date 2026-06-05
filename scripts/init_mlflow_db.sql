-- Dedicated database for MLflow (avoids Alembic conflicts with Airflow on processed_db)
CREATE DATABASE mlflow_db;
GRANT ALL PRIVILEGES ON DATABASE mlflow_db TO pipeline_user;
