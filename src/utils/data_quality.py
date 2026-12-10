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


def check_duplicates(
        df: DataFrame,
        columns: list,
        dataset_name: str
):
    """
    Checks duplicate records based on specified columns.

    Parameters:
        df: Spark DataFrame
        columns: Columns used to identify duplicates
        dataset_name: Dataset name for logging

    Raises:
        ValueError: If duplicate records are found.
    """

    duplicate_count = (
        df.groupBy(columns)
        .count()
        .filter("count > 1")
        .count()
    )

    print(
        f"{dataset_name} duplicate count :{duplicate_count}"
    )

    if duplicate_count > 0:
        raise ValueError(
            f"{dataset_name} contains {duplicate_count} duplicate records"
        )

def check_range(
        df:DataFrame,
        column: str,
        min_value,
        max_value,
        dataset_name: str
):
    """
    Checks whether the values are within a specified range
    """

    invalid_count = (
        df.filter(
            (col(column) < min_value) |
            (col(column) > max_value)
        )
        .count()
    )
    print(
        f"{dataset_name}-{column} invalid range count: {invalid_count}"
    )

    if invalid_count > 0:
        raise ValueError(
            f"{dataset_name}: {column} contains {invalid_count} values outside [{min_value},{max_value}]"
        )

def check_non_negative(
        df: DataFrame,
        column: str,
        dataset_name: str
):
    """
    Checks whether values are non-negative
    """

    invalid_count = (
        df.filter(col(column) < 0)
        .count()
    )

    print(
        f"{dataset_name} - {column} negative count: {invalid_count}"
    )

    if invalid_count > 0:
        raise ValueError(
            f"{dataset_name}: {column} contains {invalid_count} negative values"
        )

def check_positive(
        df: DataFrame,
        column: str,
        dataset_name: str
):
    """
    Checks whether values are strictly positive
    """

    invalid_count = (
        df.filter(col(column) <= 0)
        .count()
    )

    print(
        f"{dataset_name} - {column} non-positive count: {invalid_count}"
    )

    if invalid_count > 0:
        raise ValueError(
            f"{dataset_name}: {column} contains {invalid_count} non-positive values"
        )

def check_date_order(
    df: DataFrame,
    start_column: str,
    end_column: str,
    dataset_name: str
):
    """
    Checks whether end date occurs after start date.
    """

    invalid_count = (
        df.filter(
            col(end_column) < col(start_column)
        )
        .count()
    )

    print(
        f"{dataset_name} - invalid date order count: {invalid_count}"
    )

    if invalid_count > 0:
        raise ValueError(
            f"{dataset_name}: {invalid_count} records have invalid date order"
        )