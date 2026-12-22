# PySpark Data Processing — Wine Quality Dataset

## Sprint 15: Data Processing with PySpark

This assignment extends the original Wine Quality RDD exercise into a small batch data-processing pipeline. The dataset is intentionally small enough to run locally. Spark is designed for datasets that can be distributed across partitions and, in production, across multiple machines.

The goal is not only to learn PySpark syntax, but to understand **why distributed data processing works differently from pandas on a single machine**.

## Pipeline

`Raw Wine CSV -> Validate -> Clean -> RDD -> DataFrame -> Analyze Spark Execution -> Aggregate -> Parquet -> Data Insights`

## Dataset

Use the provided UCI Wine Quality red and white CSV files. Preserve the original chemical features and derive `wine_type` from the input file.

## Project structure

```text
.
├── README.md
├── main.py
├── requirements.txt
├── pyproject.toml
├── input/
│   ├── winequality-red.csv
│   └── winequality-white.csv
├── src/
│   ├── __init__.py
│   ├── logger.py
│   ├── spark.py
│   ├── tasks.py
│   ├── data_quality.py
│   ├── dataframe_tasks.py
│   └── parquet_tasks.py
├── tests/
│   ├── conftest.py
│   ├── test_tasks.py
│   ├── test_data_quality.py
│   └── test_dataframe_tasks.py
├── output/
│   └── parquet/
└── reports/
    └── insights.md
```

## Setup

```bash
python -m venv venv
```

Windows:

```powershell
.\venv\Scripts\activate
```

Linux/macOS:

```bash
source venv/bin/activate
```

Then:

```bash
pip install -r requirements.txt
pytest
python main.py
```

## Part 1 — RDD Fundamentals

Complete the original RDD functions in `src/tasks.py`. Load red and white CSV files, remove headers, parse rows, append `wine_type`, use `map`, `filter`, `aggregate`, key-value RDDs and `reduceByKey`, calculate quality distribution and average alcohol, compare red and white wine, and save required results.

Be able to explain: **What makes an RDD a distributed collection rather than a Python list?**

## Part 2 — Data Cleaning

Implement `src/data_quality.py`. Detect malformed rows, unexpected column counts, missing values, invalid numeric values, invalid quality/alcohol and duplicates. Report total, valid, invalid and duplicate counts.

Do not allow ordinary bad input rows to crash the whole pipeline. Explain why validation is important in a production batch pipeline.

## Part 3 — Spark DataFrame API

Implement `src/dataframe_tasks.py` using `SparkSession`, `spark.read.csv()`, an explicit schema, `select`, `filter`, `withColumn`, `groupBy`, `agg` and `orderBy`.

Produce:

- quality distribution;
- average alcohol by wine type;
- average alcohol by quality;
- red vs. white comparison.

Compare RDD and DataFrame approaches in terms of readability, schema awareness, optimization and production usage.

## Part 4 — Transformations, Actions and Lazy Evaluation

Classify operations you used as **Transformation** or **Action**. Build a small experiment where transformations are defined first and an action is triggered later.

Key question: **When does Spark actually execute transformations?**

## Part 5 — Partitions

Inspect partition counts using `getNumPartitions()` / DataFrame RDD access. Experiment with 2, 4 and 8 partitions using the provided repartition helpers.

Explain what a partition is and how it relates to parallel processing. Do not claim that more partitions must make this small dataset faster.

## Part 6 — DAG and Lineage

Inspect RDD lineage with `toDebugString()` and a DataFrame execution plan with `explain()`.

Explain what the lineage/execution plan tells you. Compare the idea with a dbt DAG, while noting that a dbt dependency DAG and a Spark execution DAG are different concepts.

## Part 7 — Shuffle

Use aggregation examples to identify operations that can cause a shuffle. Explain why shuffle is expensive and why `reduceByKey` is commonly preferable to `groupByKey` for simple key-based aggregation.

No advanced Spark tuning is required.

## Part 8 — Cache / Persistence

Choose a reusable RDD or DataFrame. Run an action without caching, measure it, then use `cache()` or `persist()` and repeat the action.

Record the timings, but **do not treat execution time as a test assertion**. The Wine Quality dataset is small, so results may be minor or unstable.

## Part 9 — Parquet

Implement `src/parquet_tasks.py` and complete this pipeline:

`CSV -> PySpark -> Schema -> Cleaning -> Transformation -> Aggregation -> Parquet`

Write the cleaned dataset to `output/parquet`, read it back, and verify record count and schema. Explain CSV vs. Parquet, columnar storage and why Parquet is common in Data Engineering pipelines.

This stage directly prepares you for the Sprint 18 batch pipeline project.

## Part 10 — Data Insights

Complete `reports/insights.md` with 3–5 observations based on your Spark results. Consider alcohol vs. quality, red/white quality distribution, average alcohol, acidity vs. quality and residual sugar.

**Observed relationship does not imply causation.**

## Part 11 — pandas vs. PySpark

Compare these concepts:

| pandas | PySpark |
|---|---|
| `pd.read_csv()` | `spark.read.csv()` |
| column selection | `select()` |
| boolean filtering | `filter()` |
| `groupby()` | `groupBy()` |
| `mean()` | `agg(avg(...))` |
| `to_csv()` | `write.parquet()` |

Answer: **What changes when the dataset no longer fits into the memory of one computer?**

## Bonus — Synthetic Scaling

Optionally create 10x, 100x or 1000x copies of the dataset and repeat selected partition, cache and aggregation experiments.

Clearly label this as **synthetic scaling**. Duplicated rows are not new real wine observations.

## Testing, Logging and Error Handling

Extend the provided tests where useful. Test RDD functions, cleaning rules, DataFrame transformations and aggregations. Do not test performance using execution-time thresholds.

Use the existing logger for loading, record counts, invalid records, major pipeline stages, output paths and errors. Keep logging supportive rather than turning it into a separate assignment.

## Acceptance Criteria

- [ ] Project runs locally.
- [ ] Automated tests pass.
- [ ] Both datasets are loaded.
- [ ] Invalid records and duplicates are handled.
- [ ] RDD analysis is completed.
- [ ] DataFrame analysis is completed.
- [ ] Quality and alcohol analyses are completed.
- [ ] 2, 4 and 8 partitions are investigated.
- [ ] Transformations and actions are identified.
- [ ] Lazy evaluation is demonstrated and explained.
- [ ] RDD lineage and DataFrame execution plan are inspected.
- [ ] Shuffle is explained using assignment operations.
- [ ] Cache/persistence experiment is completed.
- [ ] Cleaned data is written to Parquet and read back.
- [ ] Parquet schema and record count are verified.
- [ ] 3–5 data insights are documented.
- [ ] pandas vs. PySpark comparison is completed.

## Definition of Done

You should be able to say:

> **I can explain not only how to write PySpark code, but why distributed data processing works differently from pandas on a single machine.**

You are **not** expected to configure Spark clusters, Kubernetes, YARN, cloud infrastructure, Kafka, Airflow or advanced Spark tuning in this assignment.
