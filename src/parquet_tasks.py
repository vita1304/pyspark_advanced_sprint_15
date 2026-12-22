"""Parquet stage of the Wine Quality batch-processing exercise."""

from pyspark.sql import DataFrame, SparkSession


def write_cleaned_parquet(df: DataFrame, output_path: str) -> None:
    """Write the cleaned dataset to Parquet.

    Choose a write mode deliberately and be ready to explain the choice.
    """
    # TODO: use DataFrameWriter.parquet().
    df.write.mode("overwrite").parquet(output_path)


def read_parquet(spark: SparkSession, input_path: str) -> DataFrame:
    """Read a Parquet dataset back into Spark."""
    # TODO: use spark.read.parquet().
    return spark.read.parquet(input_path)


def verify_parquet_round_trip(source_df: DataFrame,
                              reloaded_df: DataFrame) -> dict[str, object]:
    """Return simple checks for record count and schema consistency.

    This is an educational verification helper, not a full data-diff engine.
    """
    # TODO: compare counts and schemas and return descriptive booleans/counts.
    source_count = source_df.count()
    reloaded_count = reloaded_df.count()
    source_schema = source_df.schema.simpleString()
    reloaded_schema = reloaded_df.schema.simpleString()

    return {
        "source_count": source_count,
        "reloaded_count": reloaded_count,
        "record_count_matches": source_count == reloaded_count,
        "schema_matches": source_schema == reloaded_schema,
        "source_schema": source_schema,
        "reloaded_schema": reloaded_schema,
    }
