from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from src.ingestion.bronze_loader import run_bronze_pipeline
from src.silver.customers_silver import run_customers_silver_pipeline
from src.silver.orders_silver import run_orders_silver_pipeline
from src.silver.products_silver import run_products_silver_pipeline
from src.silver.sellers_silver  import run_sellers_silver_pipeline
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
    silver_orders = PythonOperator(
        task_id="silver_orders",
        python_callable = run_orders_silver_pipeline,
    )
    silver_products = PythonOperator(
        task_id ="silver_products",
        python_callable = run_products_silver_pipeline,
    )
    silver_sellers = PythonOperator(
        task_id = "silver_sellers",
        python_callable = run_sellers_silver_pipeline
    )

    bronze >> silver_customers >> silver_orders 
    bronze >> silver_products
    bronze >> silver_sellers