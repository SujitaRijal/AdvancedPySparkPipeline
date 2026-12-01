from src.gold.seller_metrics_gold import transform_seller_metrics

def test_seller_metrics_transformation(
    sample_sellers,
    sample_seller_orders,
    sample_seller_order_items
):
    result = transform_seller_metrics(
        sample_seller_orders,
        sample_seller_order_items,
        sample_sellers
    )

    rows = {
        row.seller_id : row
        for row in result.collect()
    }

     # Seller S1
    assert rows["S1"].total_orders == 1
    assert rows["S1"].total_products_sold == 2
    assert rows["S1"].unique_products == 2
    assert rows["S1"].total_sales == 150.0
    assert rows["S1"].average_product_price == 75.0
    assert rows["S1"].total_freight == 15.0
    assert rows["S1"].seller_rank == 2

     # Seller S2
    assert rows["S2"].total_orders == 1
    assert rows["S2"].total_products_sold == 1
    assert rows["S2"].unique_products == 1
    assert rows["S2"].total_sales == 200.0
    assert rows["S2"].average_product_price == 200.0
    assert rows["S2"].total_freight == 20.0
    assert rows["S2"].seller_rank == 1

    expected_columns = {
            "seller_id",
            "seller_city",
            "seller_state",
            "total_orders",
            "total_products_sold",
            "unique_products",
            "total_sales",
            "average_product_price",
            "total_freight",
            "first_sale_date",
            "last_sale_date",
            "seller_rank"
        }
    assert set(result.columns) == expected_columns
