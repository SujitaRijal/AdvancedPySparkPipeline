from pathlib import Path
from pyspark.sql import SparkSession
from src.utils.data_quality import check_row_count,check_nulls,check_duplicates,check_range
from pyspark.sql.functions import col, to_timestamp

def get_spark_session():
    return(
        SparkSession.builder.appName("Silver Layer - Order Reviews").getOrCreate()
    )

TIMESTAMP_COLUMNS = [
    "review_creation_date",
    "review_answer_timestamp",
]

def read_bronze_order_reviews(spark):
    bronze_path = Path("data/bronze/reviews")
    print(f"Reading bronze order reviews: {bronze_path}")
    df = spark.read.parquet(str(bronze_path))
    return df

def read_silver_orders(spark):
    silver_path = Path("data/silver/orders")
    print(f"Reading silver orders :{silver_path}")
    df = spark.read.parquet(str(silver_path))
    return df

def validate_order_references(order_reviews,orders):
    invalid_records = (
        order_reviews.alias("r")
        .join(
            orders.alias("o"),
            on="order_id",
            how="left_anti"
        )
    )
    invalid_count = invalid_records.count()
    print(f"Order reviews with invalid order_id: {invalid_count}")
    if invalid_count > 0:
        raise Exception(
            f"Referential integrity failed: {invalid_count} order reviews have invalid order_id"
        )


def transform_order_reviews(df):
    for column_name in TIMESTAMP_COLUMNS:
        df = df.withColumn(
            column_name, 
            to_timestamp(
                col(column_name),
                "yyyy-MM-dd HH:mm:ss"
            )
        )
    df = df.withColumn(
            "review_score",
            col("review_score").cast("integer")
    )
    return df

def write_silver_order_reviews(df):
    silver_path = Path("data/silver/reviews")
    print(f"Writing silver order reviews: {silver_path}")
    (
        df.write
        .mode("overwrite")
        .parquet(str(silver_path))
    )
    print(f"Silver order reviews written successfully!")

def run_silver_order_reviews_pipeline():
    spark = get_spark_session()
    bronze_order_reviews = read_bronze_order_reviews(spark)
    check_row_count(
        bronze_order_reviews,
        "Bronze Order Reviews"
    )
    orders = read_silver_orders(spark)
    validate_order_references(bronze_order_reviews,orders)
    print("\nBronze Schema")
    bronze_order_reviews.printSchema()

    silver_order_reviews = transform_order_reviews(bronze_order_reviews)
    check_row_count(
        silver_order_reviews,
        "Silver Order Reviews"
    )
    check_nulls(
        silver_order_reviews,
        [
            "review_id",
            "order_id"
        ],
        "Silver Order reviews"
    )
    check_duplicates(
        silver_order_reviews,
        [
            "review_id",
            "order_id"
        ],
        "Silver Order Reviews"
    )
    check_range(
        silver_order_reviews,
        "review_score",
        1,
        5,
        "Silver Order Reviews"
    )
    print("\nSilver Schema")
    silver_order_reviews.printSchema()

    write_silver_order_reviews(silver_order_reviews)
    spark.stop()

if __name__=="__main__":
    run_silver_order_reviews_pipeline()
