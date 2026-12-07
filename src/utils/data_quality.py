from pyspark.sql import DataFrame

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