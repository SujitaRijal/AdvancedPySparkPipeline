from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
from src.ingestion.bronze_loader import run_bronze_pipeline
from src.silver.customers_silver import run_customers_silver_pipeline
from src.silver.orders_silver import run_orders_silver_pipeline
from src.silver.products_silver import run_products_silver_pipeline
from src.silver.sellers_silver import run_sellers_silver_pipeline
from src.silver.order_items_silver import run_order_items_silver_pipeline
from src.silver.payments_silver import run_payments_silver_pipeline
from src.silver.prodcategory_translation_silver import run_silver_category_translation_pipeline
from src.silver.order_reviews_silver import run_silver_order_reviews_pipeline
from src.gold.sales_summary_gold import run_sales_summary_gold_pipeline
from src.gold.customer_metrics_gold import run_customer_metrics_gold_pipeline
from src.gold.product_metrics_gold import run_product_metrics_gold_pipeline
from src.gold.seller_metrics_gold import run_seller_metrics_gold_pipeline

from airflow.utils.context import Context


def task_failure_alert(context: Context):
    task_instance = context["task_instance"]
    dag_id = context["dag"].dag_id
    task_id = task_instance.task_id
    print(
        f"""
        TASK FAILED
        DAG : {dag_id}
        TASK : {task_id}
        """
    )

default_args = {
    "owner" : "Sujita Rijal",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback" : task_failure_alert,
}

with DAG(
    dag_id = "ecommerce_pipeline",
    default_args = default_args,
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
    gold_sales_summary = PythonOperator(
        task_id = "gold_sales_summary",
        python_callable = run_sales_summary_gold_pipeline,
    )
    gold_customers_metrics = PythonOperator(
        task_id = "gold_customers_metrics",
        python_callable = run_customer_metrics_gold_pipeline,
    )
    gold_products_metrics = PythonOperator(
        task_id = "gold_products_metrics",
        python_callable = run_product_metrics_gold_pipeline,
    )
    gold_seller_metrics = PythonOperator(
        task_id = "gold_seller_metrics",
        python_callable = run_seller_metrics_gold_pipeline,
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

    silver_orders >> gold_sales_summary
    silver_order_items >> gold_sales_summary
    silver_payments >> gold_sales_summary

    silver_customers >> gold_customers_metrics
    silver_orders >> gold_customers_metrics
    silver_order_items >> gold_customers_metrics
    silver_payments >> gold_customers_metrics

    silver_order_items >> gold_products_metrics
    silver_orders >> gold_products_metrics
    silver_customers >> gold_products_metrics
    silver_products >> gold_products_metrics
    silver_products_translation >> gold_products_metrics

    silver_orders >> gold_seller_metrics
    silver_order_items >> gold_seller_metrics
    silver_sellers >> gold_seller_metrics


    gold_sales_summary >> gold_customers_metrics
    gold_customers_metrics >> gold_products_metrics
    gold_products_metrics >> gold_seller_metrics
