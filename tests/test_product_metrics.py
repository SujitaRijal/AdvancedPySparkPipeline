from src.gold.product_metrics_gold import transform_product_metrics

def test_product_metrics_transformation(
        sample_product_customers,
        sample_product_orders,
        sample_product_order_items,
        sample_products,
        sample_product_translation,
):
    result = transform_product_metrics(
        sample_product_customers,
        sample_product_orders,
        sample_product_order_items,
        sample_products,
        sample_product_translation
    )

    assert result.count() == 2

    rows = {
        row.product_id :row
        for row in result.collect()
    }

    #Product P1 Validation
    assert rows["P1"].product_category_name == "cat1"
    assert rows["P1"].product_category_name_english == "Electronics"
    assert rows["P1"].total_orders == 1
    assert rows["P1"].total_quantity_sold == 1
    assert rows["P1"].total_sales == 100.0
    assert rows["P1"].average_price == 100.0
    assert rows["P1"].total_freight == 10.0
    assert rows["P1"].unique_customers == 1

    #Product P2 Validation
    assert rows["P2"].product_category_name == "cat2"
    assert rows["P2"].product_category_name_english == "Books"
    assert rows["P2"].total_orders == 1
    assert rows["P2"].total_quantity_sold == 1
    assert rows["P2"].total_sales == 200.0
    assert rows["P2"].average_price == 200.0
    assert rows["P2"].total_freight == 20.0
    assert rows["P2"].unique_customers == 1

    expected_columns = {
        "product_id",
        "product_category_name",
        "product_category_name_english",
        "total_orders",
        "total_quantity_sold",
        "total_sales",
        "average_price",
        "total_freight",
        "unique_customers",
        "first_sale_date",
        "last_sale_date",
        "product_rank"
    }
    assert set(result.columns) == expected_columns