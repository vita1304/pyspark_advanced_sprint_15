"""Entry point for the Wine Quality PySpark assignment.

Use this file to connect the assignment stages. Do not put transformation
logic here; implement it in the modules under ``src``.
"""
import time

from src.data_quality import (
    data_quality_summary,
    remove_duplicates,
    split_valid_invalid,
)
from src.dataframe_tasks import (
    average_alcohol_by_quality_df,
    average_alcohol_by_type_df,
    clean_wine_dataframe,
    load_wine_dataframe,
    quality_distribution_df,
    red_vs_white_comparison_df,
    repartition_for_experiment,
)
from src.parquet_tasks import (
    read_parquet,
    verify_parquet_round_trip,
    write_cleaned_parquet,
)
from src.spark import start_spark_session
from src.tasks import (
    compute_analysis_by_type,
    compute_average_feature,
    filter_wines_by_quality,
    get_partition_count,
    get_rdd_lineage,
    load_dataset,
    quality_distribution,
    repartition_rdd,
)


RED_PATH = "input/winequality-red.csv"
WHITE_PATH = "input/winequality-white.csv"
PARQUET_OUTPUT = "output/parquet"

from src.spark import start_spark_session


if __name__ == "__main__":
    spark, logger = start_spark_session(number_cores=2, memory_gb=1)

    try:
        logger.info("Wine Quality PySpark pipeline started.")

        # TODO Part 1: run the original RDD analysis using spark.sparkContext.
        # TODO Part 2: validate/clean the input and log data-quality counts.
        # TODO Part 3: load and analyze the same data with DataFrames.
        # TODO Parts 4-8: run the execution experiments described in README.md.
        # TODO Part 9: write the cleaned DataFrame to Parquet and read it back.
        # TODO Part 10: record 3-5 evidence-based insights in reports/insights.md.
        sc = spark.sparkContext

        # Part 1
        red_rdd = load_dataset(sc, RED_PATH, "red")
        white_rdd = load_dataset(sc, WHITE_PATH, "white")
        combined_rdd = red_rdd.union(white_rdd)

        high_quality = filter_wines_by_quality(combined_rdd, 7, "gte")
        avg_alcohol_rdd = compute_average_feature(combined_rdd, 10)
        q_dist_rdd = quality_distribution(combined_rdd).collect()
        by_type_rdd = compute_analysis_by_type(combined_rdd).collect()

        logger.info(f"RDD total rows: {combined_rdd.count()}")
        logger.info(f"RDD high quality (>=7): {high_quality.count()}")
        logger.info(f"RDD average alcohol: {avg_alcohol_rdd:.4f}")
        logger.info(f"RDD quality distribution: {sorted(q_dist_rdd)}")
        logger.info(f"RDD avg alcohol by type: {by_type_rdd}")

        # Part 2
        raw_red = sc.textFile(RED_PATH)
        raw_white = sc.textFile(WHITE_PATH)
        valid_red, invalid_red = split_valid_invalid(raw_red, "red")
        valid_white, invalid_white = split_valid_invalid(raw_white, "white")

        valid_all = valid_red.union(valid_white)
        invalid_count = invalid_red.count() + invalid_white.count()
        valid_count = valid_all.count()
        clean_rdd, dup_count = remove_duplicates(valid_all)

        summary = data_quality_summary(
            total=valid_count + invalid_count,
            valid=valid_count,
            invalid=invalid_count,
            duplicates=dup_count,
        )
        logger.info(f"Data quality summary: {summary}")

        # Part 3
        red_df = load_wine_dataframe(spark, RED_PATH, "red")
        white_df = load_wine_dataframe(spark, WHITE_PATH, "white")
        combined_df = clean_wine_dataframe(red_df.unionByName(white_df))

        logger.info("Quality distribution (DataFrame):")
        quality_distribution_df(combined_df).show()

        logger.info("Average alcohol by wine type (DataFrame):")
        average_alcohol_by_type_df(combined_df).show()

        logger.info("Average alcohol by quality (DataFrame):")
        average_alcohol_by_quality_df(combined_df).show()

        logger.info("Red vs. white comparison (DataFrame):")
        red_vs_white_comparison_df(combined_df).show()

        # Part 4-6
        logger.info(f"Default RDD partitions: {get_partition_count(combined_rdd)}")
        for p in (2, 4, 8):
            r_rdd = repartition_rdd(clean_rdd, p)
            r_df = repartition_for_experiment(combined_df, p)
            logger.info(
                f"Repartitioned to {p}: RDD={get_partition_count(r_rdd)}, "
                f"DF={r_df.rdd.getNumPartitions()}"
            )

        logger.info(f"RDD Lineage:\n{get_rdd_lineage(high_quality)}")
        logger.info("DataFrame execution plan:")
        quality_distribution_df(combined_df).explain()

        # Part 8
        t0 = time.perf_counter()
        _ = combined_df.count()
        t_no_cache = time.perf_counter() - t0

        combined_df.cache()
        _ = combined_df.count()  # materialize cache
        t1 = time.perf_counter()
        _ = combined_df.count()
        t_cached = time.perf_counter() - t1

        logger.info(
            f"Cache experiment: without_cache={t_no_cache:.4f}s, "
            f"with_cache={t_cached:.4f}s"
        )

        # Part 9
        write_cleaned_parquet(combined_df, PARQUET_OUTPUT)
        reloaded_df = read_parquet(spark, PARQUET_OUTPUT)
        check = verify_parquet_round_trip(combined_df, reloaded_df)
        logger.info(f"Parquet verification: {check}")

        combined_df.unpersist()
        logger.info("Wine Quality PySpark pipeline finished.")
    except Exception as exc:
        logger.error(f"Pipeline failed: {exc}")
        raise
    finally:
        spark.stop()
