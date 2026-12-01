import os

os.environ["PYSPARK_PYTHON"] = r"C:\Users\LENOVO\Desktop\AdvancedPySparkPipeline\.venv\Scripts\python.exe"
os.environ["PYSPARK_DRIVER_PYTHON"] = r"C:\Users\LENOVO\Desktop\AdvancedPySparkPipeline\.venv\Scripts\python.exe"
from src.gold.sales_summary_gold import transform_sales_summary

def test_sales_summary_transformation(
        spark,
        sample_orders,
        sample_order_items,
        sample_payments
):

    result = transform_sales_summary(
        sample_orders,
        sample_order_items,
        sample_payments
    )

    assert result.count() == 1
    row = result.collect()[0]

    assert row.total_orders == 2
    assert row.total_items_sold == 3
    assert row.total_product_sales == 350.0
    assert row.total_revenue == 385.0

    expected_columns = {
        "order_date",
        "total_orders",
        "total_items_sold",
        "total_revenue",
        "total_product_sales",
        "total_freight",
        "avg_order_value",
        "previous_day_revenue",
        "revenue_growth",
        "cumulative_revenue",
        "7_day_avg_revenue"
    }
    assert set(result.columns) == expected_columns