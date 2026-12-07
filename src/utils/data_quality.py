from pyspark.sql import DataFrame
from pyspark.sql.functions import col,when,count

def check_row_count(df: DataFrame, dataset_name: str) -> int:
    """
    Ensures the Dataframe is not empty.
    Parameters:
        df: Spark DataFrame
        dataset_name: Name of the dataset for logging

    Returns:
        Number of rows

    Raises:
        ValueError: If the DataFrame contains no rows.
    """

    row_count = df.count()
    print(f"{dataset_name} row count :{row_count}")
    if row_count == 0:
        raise ValueError(
            f"{dataset_name} contains no records"
        )
    return row_count

def check_nulls(df: DataFrame, columns: list, dataset_name: str):
    """
    Checks whether specified columns contain null values.
    Parameters:
        df: Spark Dataframe
        columns: List of columns to check
        dataset_name: dataset name for logging
    Raises:
        ValueError: If null values are found.
    """

    null_counts = (
        df.select(
            [
                count(
                    when(col(column).isNull(),column)
                ).alias(column)
                for column in columns
            ]
        )
        .collect()[0]
        .asDict()
    )

    for column, null_count in null_counts.items():
        print(
            f"{dataset_name} - {column} null count:{null_count}"
        )
        if null_count > 0:
            raise ValueError(
                f"{dataset_name} contains {null_count} null values in {column}"
            )