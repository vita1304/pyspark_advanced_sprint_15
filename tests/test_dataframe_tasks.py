"""Public tests for DataFrame transformations and Parquet round-trip."""

from dataframe_tasks import (
    average_alcohol_by_type_df,
    quality_distribution_df,
    repartition_for_experiment,
    wine_schema,
)
from parquet_tasks import read_parquet, verify_parquet_round_trip, write_cleaned_parquet


def sample_df(spark):
    schema = wine_schema()
    rows = [
        (7.4, 0.70, 0.0, 1.9, 0.076, 11.0, 34.0, 0.9978, 3.51, 0.56, 9.4, 5),
        (7.8, 0.88, 0.0, 2.6, 0.098, 25.0, 67.0, 0.9968, 3.20, 0.68, 10.5, 7),
    ]
    return spark.createDataFrame(rows, schema).withColumn("wine_type", __import__("pyspark.sql.functions", fromlist=["lit"]).lit("red"))


def test_schema_has_source_columns():
    assert len(wine_schema().fields) == 12
    assert "quality" in wine_schema().fieldNames()


def test_quality_distribution_df(spark):
    result = quality_distribution_df(sample_df(spark)).collect()
    assert len(result) == 2


def test_average_alcohol_by_type_df(spark):
    result = average_alcohol_by_type_df(sample_df(spark)).first()
    assert result["wine_type"] == "red"


def test_repartition_for_experiment(spark):
    assert repartition_for_experiment(sample_df(spark), 4).rdd.getNumPartitions() == 4


def test_parquet_round_trip(spark, tmp_path):
    source = sample_df(spark)
    path = str(tmp_path / "wine.parquet")
    write_cleaned_parquet(source, path)
    reloaded = read_parquet(spark, path)
    checks = verify_parquet_round_trip(source, reloaded)
    assert checks["record_count_matches"] is True
    assert checks["schema_matches"] is True
