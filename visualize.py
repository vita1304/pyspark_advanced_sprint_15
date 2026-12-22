from pathlib import Path

import matplotlib.pyplot as plt
from pyspark.sql import functions as F

from src.parquet_tasks import read_parquet
from src.spark import start_spark_session

PARQUET_PATH = "output/parquet"
IMG_DIR = Path("img")


def main() -> None:
    IMG_DIR.mkdir(parents=True, exist_ok=True)
    spark, logger = start_spark_session(number_cores=2, memory_gb=1)

    try:
        df = read_parquet(spark, PARQUET_PATH)
        
        #1
        q_dist = (
            df.groupBy("quality", "wine_type")
            .count()
            .orderBy("quality", "wine_type")
            .toPandas()
        )
        pivot_q = q_dist.pivot(index="quality", columns="wine_type", values="count").fillna(0)
        ax = pivot_q.plot(kind="bar", figsize=(8, 5), color=["#9b2226", "#e9c46a"])
        ax.set_title("Wine Quality Distribution (Red vs White)")
        ax.set_xlabel("Quality Score")
        ax.set_ylabel("Number of Wines")
        ax.legend(title="Wine Type")
        plt.xticks(rotation=0)
        plt.tight_layout()
        plt.savefig(IMG_DIR / "quality_distribution.png", dpi=150)
        plt.close()

        #2
        alc_by_q = (
            df.groupBy("quality")
            .agg(F.avg("alcohol").alias("avg_alcohol"))
            .orderBy("quality")
            .toPandas()
        )
        plt.figure(figsize=(8, 5))
        plt.plot(alc_by_q["quality"], alc_by_q["avg_alcohol"], marker="o", linewidth=2, color="#264653")
        plt.title("Average Alcohol Content by Quality Score")
        plt.xlabel("Quality Score")
        plt.ylabel("Average Alcohol (%)")
        plt.grid(True, linestyle="--", alpha=0.5)
        plt.tight_layout()
        plt.savefig(IMG_DIR / "avg_alcohol_by_quality.png", dpi=150)
        plt.close()

        #3
        comp = (
            df.groupBy("wine_type")
            .agg(
                F.count("*").alias("count"),
                F.round(F.avg("alcohol"), 2).alias("avg_alcohol"),
                F.round(F.avg("fixed acidity"), 2).alias("avg_fixed_acidity"),
                F.round(F.avg("volatile acidity"), 2).alias("avg_volatile_acidity"),
                F.round(F.avg("residual sugar"), 2).alias("avg_residual_sugar"),
                F.round(F.avg("quality"), 2).alias("avg_quality"),
            )
            .orderBy("wine_type")
            .toPandas()
        )
        metrics = ["avg_alcohol", "avg_fixed_acidity", "avg_residual_sugar", "avg_quality"]
        labels = ["Alcohol (%)", "Fixed Acidity", "Residual Sugar", "Quality Score"]
        fig, axes = plt.subplots(2, 2, figsize=(9, 6))
        for ax, col, label in zip(axes.flat, metrics, labels):
            ax.bar(comp["wine_type"], comp[col], color=["#9b2226", "#e9c46a"])
            ax.set_title(label)
            ax.set_ylabel("Average")
            for i, val in enumerate(comp[col]):
                ax.text(i, val, f"{val:.2f}", ha="center", va="bottom", fontsize=9)
        fig.suptitle("Red vs White Wine — Key Averages", fontsize=13)
        plt.tight_layout()
        plt.savefig(IMG_DIR / "red_vs_white_comparison.png", dpi=150)
        plt.close()

        logger.info("Charts saved to img/.")
        print("\n=== SUMMARY FOR insights.md ===")
        print("\nComparison (Red vs White):")
        print(comp.to_string(index=False))
        print("\nAverage Alcohol by Quality:")
        print(alc_by_q.to_string(index=False))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()