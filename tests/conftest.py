import os
import sys
import pytest
from pyspark.sql import SparkSession

os.environ["PYSPARK_PYTHON"]= sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"]= sys.executable


@pytest.fixture(scope="session")
def spark():
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("PySpark Tests")
        .config("spark.driver.host", "localhost")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    yield spark
    spark.stop()

@pytest.fixture
def sample_orders(spark):
    return spark.createDataFrame(
        [
            ("01","2025-01-01 10:00:00"),
            ("02","2025-01-01 12:00:00"),
        ],
        [
            "order_id",
            "order_purchase_timestamp"
        ]
    )

@pytest.fixture
def sample_order_items(spark):
    return spark.createDataFrame(
        [
            ("01",1,100.0,10.0),
            ("01",2,50.0,5.0),
            ("02",1,200.0,20.0),
        ],
        [
            "order_id",
            "order_item_id",
            "price",
            "freight_value"
        ]
    )

@pytest.fixture 
def sample_payments(spark):
    return spark.createDataFrame(
        [
            ("01",165.0),
            ("02",220.0),
        ],
        [
            "order_id",
            "payment_value"
        ]
    )

@pytest.fixture
def sample_customers(spark):
    return spark.createDataFrame(
        [
            ("C1","U1","Kathmandu", "NP"),
            ("C2","U2","Pokhara","NP"),
        ],
        [
            "customer_id",
            "customer_unique_id",
            "customer_city",
            "customer_state"
        ]
    )

@pytest.fixture
def sample_customer_orders(spark):
    return spark.createDataFrame(
        [
            ("01","C1","2025-01-01 10:00:00"),
            ("02","C1","2025-01-02 10:00:00"),
            ("03","C2","2025-01-03 10:00:00"),
        ],
        [
            "order_id",
            "customer_id",
            "order_purchase_timestamp"
        ]
    )

@pytest.fixture
def sample_customer_order_items(spark):
    return spark.createDataFrame(
        [
            ("01",1,100.0),
            ("01",2,50.0),
            ("02",1,200.0),
            ("03",1,300.0),
        ],
        [
            "order_id",
            "order_item_id",
            "price"
        ]
    )

@pytest.fixture
def sample_customer_payments(spark):
    return spark.createDataFrame(
        [
            ("01",150.0),
            ("02",200.0),
            ("03",300.0),
        ],
        [
            "order_id",
            "payment_value"
        ]
    )

@pytest.fixture
def sample_products(spark):
    return spark.createDataFrame(
        [
         ("P1","cat1"),
         ("P2","cat2"),  
        ],
        [
            "product_id",
            "product_category_name"
        ]
    )

@pytest.fixture
def sample_product_translation(spark):
    return spark.createDataFrame(
        [
            ("cat1","Electronics"),
            ("cat2","Books"),
        ],
        [
            "product_category_name",
            "product_category_name_english"
        ]
    )

@pytest.fixture
def sample_product_customers(spark):
    return spark.createDataFrame(
        [
            ("C1","U1"),
            ("C2","U2"),
        ],
        [
            "customer_id",
            "customer_unique_id"
        ]
    )

@pytest.fixture
def sample_product_orders(spark):
    return spark.createDataFrame(
        [
            ("01","C1","2025-01-01 10:00:00"),
            ("02","C2","2025-01-02 12:00:00"),
        ], 
        [
            "order_id",
            "customer_id",
            "order_purchase_timestamp"
        ]
    )

@pytest.fixture
def sample_product_order_items(spark):
    return spark.createDataFrame(
        [
            ("01","P1","S1",2,100.0,10.0),
            ("02","P2","S2",1,200.0,20.0),
        ],
        [
            "order_id",
            "product_id",
            "seller_id",
            "order_item_id",
            "price",
            "freight_value"
        ]
    )

@pytest.fixture
def sample_sellers(spark):
    return spark.createDataFrame(
        [
            ("S1","Kathmandu","NR"),
            ("S2","Pokhara", "KP"),
        ],
        [
            "seller_id",
            "seller_city",
            "seller_state"
        ]
    )

@pytest.fixture
def sample_seller_orders(spark):
    return spark.createDataFrame(
        [
            ("O1","2025-01-01 10:00:00"),
            ("O2", "2025-01-02 12:00:00"),
        ],
        [
            "order_id",
            "order_purchase_timestamp"
        ]
    )
@pytest.fixture
def sample_seller_order_items(spark):
    return spark.createDataFrame(
        [
            ("O1","S1","P1",1,100.0,10.0),
            ("O1","S1","P2",2,50.0,5.0),
            ("O2","S2","P3",1,200.0,20.0)
        ],
        [
            "order_id",
            "seller_id",
            "product_id",
            "order_item_id",
            "price",
            "freight_value"
        ]
    )