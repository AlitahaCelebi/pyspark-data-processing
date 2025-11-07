"""
Data Transformation Functions for PySpark
"""
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, when, lit, concat, lower, upper, trim,
    regexp_replace, split, explode, udf
)
from pyspark.sql.types import StringType, IntegerType


def clean_string_columns(df: DataFrame, columns: list) -> DataFrame:
    """
    Clean string columns (trim, lowercase)

    Args:
        df: Input DataFrame
        columns: List of column names to clean

    Returns:
        Cleaned DataFrame
    """
    for column in columns:
        df = df.withColumn(column, trim(lower(col(column))))

    return df


def handle_missing_values(df: DataFrame, strategy: str = "drop") -> DataFrame:
    """
    Handle missing values

    Args:
        df: Input DataFrame
        strategy: 'drop', 'fill', or 'flag'

    Returns:
        DataFrame with handled missing values
    """
    if strategy == "drop":
        return df.dropna()

    elif strategy == "fill":
        # Fill numeric with 0, string with 'Unknown'
        string_cols = [f.name for f in df.schema.fields if f.dataType == StringType()]
        numeric_cols = [f.name for f in df.schema.fields if f.dataType == IntegerType()]

        df = df.fillna({col: "Unknown" for col in string_cols})
        df = df.fillna({col: 0 for col in numeric_cols})

        return df

    elif strategy == "flag":
        # Add flag columns for missing values
        for column in df.columns:
            df = df.withColumn(f"{column}_is_null", col(column).isNull().cast("int"))

        return df

    return df


def remove_duplicates(df: DataFrame, subset: list = None) -> DataFrame:
    """
    Remove duplicate rows

    Args:
        df: Input DataFrame
        subset: Columns to consider for duplicates

    Returns:
        Deduplicated DataFrame
    """
    return df.dropDuplicates(subset=subset)


def create_derived_columns(df: DataFrame) -> DataFrame:
    """
    Create derived/calculated columns

    Args:
        df: Input DataFrame

    Returns:
        DataFrame with new columns
    """
    # Example: Create full name from first and last name
    if "first_name" in df.columns and "last_name" in df.columns:
        df = df.withColumn("full_name", concat(col("first_name"), lit(" "), col("last_name")))

    return df
