"""Spark DataFrame tasks for the Wine Quality assignment.

This module intentionally provides function signatures and guidance rather
than complete solutions.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructField, StructType
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StructField, StructType


def wine_schema() -> StructType:
    """Return an explicit schema for the Wine Quality CSV files.

    Include the 12 source columns. ``wine_type`` is added after loading.
    """
    # TODO: define StructType/StructField entries with appropriate types.
    return StructType([
        StructField("fixed acidity", DoubleType(), True),
        StructField("volatile acidity", DoubleType(), True),
        StructField("citric acid", DoubleType(), True),
        StructField("residual sugar", DoubleType(), True),
        StructField("chlorides", DoubleType(), True),
        StructField("free sulfur dioxide", DoubleType(), True),
        StructField("total sulfur dioxide", DoubleType(), True),
        StructField("density", DoubleType(), True),
        StructField("pH", DoubleType(), True),
        StructField("sulphates", DoubleType(), True),
        StructField("alcohol", DoubleType(), True),
        StructField("quality", IntegerType(), True),
    ])


def load_wine_dataframe(spark: SparkSession, file_path: str,
                        wine_type: str) -> DataFrame:
    """Read a wine CSV with an explicit schema and add ``wine_type``.

    Use ``spark.read.csv`` rather than converting an RDD to a DataFrame.
    """
    # TODO: use header=True and the schema returned by wine_schema().
    return (
        spark.read.csv(
            file_path,
            sep=";",
            header=True,
            schema=wine_schema(),
        )
        .withColumn("wine_type", F.lit(wine_type))
    )


def clean_wine_dataframe(df: DataFrame) -> DataFrame:
    """Return a cleaned DataFrame.

    Handle missing/invalid values, invalid quality/alcohol and duplicates.
    Keep the transformation chain readable so students can inspect its plan.
    """
    # TODO: implement with DataFrame transformations.
    return (
        df
        .dropna()
        .filter((F.col("quality") >= 0) & (F.col("quality") <= 10))
        .filter(F.col("alcohol") > 0)
        .dropDuplicates()
    )


def quality_distribution_df(df: DataFrame) -> DataFrame:
    """Return wine counts grouped by quality and ordered by quality."""
    # TODO: groupBy + agg/count + orderBy.
    return (
        df
        .groupBy("quality")
        .agg(F.count("*").alias("count"))
        .orderBy("quality")
    )


def average_alcohol_by_type_df(df: DataFrame) -> DataFrame:
    """Return average alcohol content for red and white wine."""
    # TODO: groupBy wine_type and aggregate avg(alcohol).
    return (
        df
        .groupBy("wine_type")
        .agg(F.avg("alcohol").alias("avg_alcohol"))
        .orderBy("wine_type")
    )


def average_alcohol_by_quality_df(df: DataFrame) -> DataFrame:
    """Return average alcohol content for each quality score."""
    # TODO: groupBy quality, aggregate and order results.
    return (
        df
        .groupBy("quality")
        .agg(F.avg("alcohol").alias("avg_alcohol"))
        .orderBy("quality")
    )


def red_vs_white_comparison_df(df: DataFrame) -> DataFrame:
    """Create a compact red-vs-white aggregate comparison.

    Include record count and useful averages such as alcohol, acidity and
    residual sugar. Exact aliases should be clear and stable for tests.
    """
    # TODO: implement using groupBy/agg.
    return (
        df
        .groupBy("wine_type")
        .agg(
            F.count("*").alias("count"),
            F.avg("alcohol").alias("avg_alcohol"),
            F.avg("fixed acidity").alias("avg_fixed_acidity"),
            F.avg("volatile acidity").alias("avg_volatile_acidity"),
            F.avg("residual sugar").alias("avg_residual_sugar"),
            F.avg("quality").alias("avg_quality"),
        )
        .orderBy("wine_type")
    )


def repartition_for_experiment(df: DataFrame, partitions: int) -> DataFrame:
    """Repartition a DataFrame for the 2/4/8 partition experiment."""
    if partitions <= 0:
        raise ValueError("partitions must be greater than zero")
    return df.repartition(partitions)
