"""Helpers for starting local Spark jobs used in the assignment."""

from typing import Optional

from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession

from .logger import Log4py


def start_spark(
    number_cores: int = 2,
    memory_gb: int = 4,
    app_name: str = "wine_quality_job",
    spark_config: Optional[dict[str, str]] = None,
) -> tuple[SparkContext, Log4py]:
    """Start a local SparkContext and logger.

    Kept for backward compatibility with the original RDD starter code.
    """
    config = dict(spark_config or {})
    config["spark.driver.memory"] = f"{memory_gb}g"

    conf = SparkConf().setAppName(app_name).setMaster(f"local[{number_cores}]")
    for key, value in config.items():
        conf.set(key, value)

    sc = SparkContext.getOrCreate(conf=conf)
    logger = Log4py(sc)
    logger.info("SparkContext started.")
    return sc, logger


def start_spark_session(
    number_cores: int = 2,
    memory_gb: int = 4,
    app_name: str = "wine_quality_dataframe_job",
    spark_config: Optional[dict[str, str]] = None,
) -> tuple[SparkSession, Log4py]:
    """Start a local SparkSession for DataFrame and Parquet tasks."""
    builder = (
        SparkSession.builder.appName(app_name)
        .master(f"local[{number_cores}]")
        .config("spark.driver.memory", f"{memory_gb}g")
    )
    for key, value in (spark_config or {}).items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    logger = Log4py(spark.sparkContext)
    logger.info("SparkSession started.")
    return spark, logger
