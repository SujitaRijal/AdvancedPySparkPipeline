from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from src.ingestion.bronze_loader import run_bronze_pipeline
from src.silver.customers_silver import run_customers_silver_pipeline
from src.silver.orders_silver import run_orders_silver_pipeline
from src.silver.products_silver import run_products_silver_pipeline
from src.silver.sellers_silver import run_sellers_silver_pipeline
from src.silver.order_items_silver import run_order_items_silver_pipeline
from src.silver.payments_silver import run_payments_silver_pipeline
from src.silver.prodcategory_translation_silver import run_silver_category_translation_pipeline
from src.silver.order_reviews_silver import run_silver_order_reviews_pipeline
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
        python_callable = run_sellers_silver_pipeline,
    )
    silver_order_items = PythonOperator(
        task_id = "silver_order_items",
        python_callable = run_order_items_silver_pipeline,
    )
    silver_payments = PythonOperator(
        task_id = "silver_payments",
        python_callable = run_payments_silver_pipeline,
    )
    silver_products_translation = PythonOperator(
        task_id = "silver_products_translation",
        python_callable = run_silver_category_translation_pipeline,
    )
    silver_order_reviews = PythonOperator(
        task_id = "silver_order_reviews",
        python_callable = run_silver_order_reviews_pipeline,
    )

    bronze >> silver_customers >> silver_orders 
    bronze >> silver_products
    bronze >> silver_sellers
    silver_orders >> silver_order_items
    silver_products >> silver_order_items
    silver_sellers >> silver_order_items
    silver_orders >> silver_payments
    bronze  >> silver_products_translation
    silver_orders >> silver_order_reviews
    