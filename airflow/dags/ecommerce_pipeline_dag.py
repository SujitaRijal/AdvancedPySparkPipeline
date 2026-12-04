from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from src.ingestion.bronze_loader import run_bronze_pipeline
from src.silver.customers_silver import run_customers_silver_pipeline

with DAG(
    dag_id = "ecommerce_pipeline",
    start_date = datetime(2026,12,2),
    schedule = None,
    catchup = False,
) as dag:
    bronze = PythonOperator(
        task_id="bronze_ingestion",
        python_callable = run_bronze_pipeline,
    )
    silver_customers = PythonOperator(
        task_id ="silver_customers",
        python_callable = run_customers_silver_pipeline,
    )

    bronze >> silver_customers