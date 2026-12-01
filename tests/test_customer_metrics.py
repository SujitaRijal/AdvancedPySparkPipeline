from src.gold.customer_metrics_gold import transform_customer_metrics

def test_customer_metrics_transformation(
        sample_customers,
        sample_customer_orders,
        sample_customer_order_items,
        sample_customer_payments
):

    result = transform_customer_metrics(
        sample_customers,
        sample_customer_orders,
        sample_customer_order_items,
        sample_customer_payments
    )
    assert result.count() == 2
    rows = {
        row.customer_unique_id :row
        for row in result.collect()
    }

    #customer U1 validation
    assert rows["U1"].total_orders == 2
    assert rows["U1"].total_items_bought == 3
    assert rows["U1"].total_product_sales == 350.0
    assert rows["U1"].total_spent == 350.0
    assert rows["U1"].avg_order_value == 175.0
    assert rows["U1"].customer_rank == 1

    assert rows["U2"].total_orders == 1
    assert rows["U2"].total_items_bought == 1
    assert rows["U2"].total_product_sales == 300.0
    assert rows["U2"].total_spent == 300.0
    assert rows["U2"].avg_order_value == 300.0
    assert rows["U2"].customer_rank == 2

    expected_columns = {
        "customer_unique_id",
        "customer_city",
        "customer_state",
        "total_orders",
        "total_items_bought",
        "total_product_sales",
        "total_spent",
        "first_order_date",
        "last_order_date",
        "avg_order_value",
        "customer_rank",
        "customer_lifetime_days",
        "avg_items_per_order",
        "customer_segment"
    }
    assert set(result.columns) == expected_columns