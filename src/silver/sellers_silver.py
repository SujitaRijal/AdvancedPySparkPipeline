from pathlib import Path
from pyspark.sql import SparkSession
from src.utils.data_quality import check_row_count,check_nulls,check_duplicates
from pyspark.sql.functions import col

def get_spark_session():
    return(
        SparkSession.builder.appName("Silver Layer - Sellers").getOrCreate()
    )

def read_bronze_sellers(spark):
    bronze_path = Path("data/bronze/sellers")
    print(f"Reading bronze sellers: {bronze_path}")
    df = spark.read.parquet(str(bronze_path))
    return df

def transform_sellers(df):
    return (
        df.withColumn(
            "seller_zip_code_prefix",
            col("seller_zip_code_prefix").cast("integer")
        )
    )

def write_silver_sellers(df):
    silver_path = Path("data/silver/sellers")
    print(f"Writing silver sellers: {silver_path}")
    (
        df.write
        .mode("overwrite")
        .parquet(str(silver_path))
    )
    print(f"Silver sellers written successfully!")

def run_sellers_silver_pipeline():
    spark = get_spark_session()
    bronze_sellers = read_bronze_sellers(spark)
    check_row_count(
        bronze_sellers,
        "Bronze Sellers"
    )
    print("\nBronze Schema")
    bronze_sellers.printSchema()

    silver_sellers = transform_sellers(bronze_sellers)
    check_row_count(
        silver_sellers,
        "Silver Sellers"
    )
    check_nulls(
        silver_sellers,
        [
            "seller_id",
            "seller_zip_code_prefix"
        ],
        "Silver Sellers"
    )
    check_duplicates(
        silver_sellers,
        [
            "seller_id"
        ],
        "Silver Sellers"
    )
    print("\nSilver Schema")
    silver_sellers.printSchema()

    write_silver_sellers(silver_sellers)
    spark.stop()

if __name__=="__main__":
    run_sellers_silver_pipeline()
