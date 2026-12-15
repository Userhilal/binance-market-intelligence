
import csv
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[2]

with open(ROOT / "config/anomaly_detection.json", encoding="utf-8") as f:
    config = json.load(f)

spark = (
    SparkSession.builder
    .appName("MonthlyScoreDriftAudit")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

try:
    df = spark.read.format("delta").load(
        config["scored_delta_path"]
    )

    required = [
        "symbol", "split", "open_time",
        "iforest_score", "kmeans_distance_score",
        "iforest_alert", "kmeans_alert", "rule_alert"
    ]

    missing = [c for c in required if c not in df.columns]

    if missing:
        raise ValueError(f"Missing columns: {missing}")

    test = (
        df.filter(F.col("split") == "test")
        .withColumn(
            "month",
            F.date_format(F.to_timestamp("open_time"), "yyyy-MM")
        )
    )

    probabilities = [0.50, 0.95, 0.99, 0.995, 0.999]

    report = (
        test.groupBy("symbol", "month")
        .agg(
            F.count("*").alias("row_count"),

            F.avg(F.col("iforest_alert").cast("double"))
            .alias("iforest_alert_rate"),

            F.avg(F.col("kmeans_alert").cast("double"))
            .alias("kmeans_alert_rate"),

            F.avg(F.col("rule_alert").cast("double"))
            .alias("rule_alert_rate"),

            F.percentile_approx(
                "kmeans_distance_score",
                probabilities,
                10000
            ).alias("kmeans_quantiles"),

            F.percentile_approx(
                "iforest_score",
                probabilities,
                10000
            ).alias("iforest_quantiles")
        )
        .orderBy("symbol", "month")
    )

    results = []

    for row in report.collect():
        item = row.asDict()

        for model in ["kmeans", "iforest"]:
            values = item.pop(f"{model}_quantiles")

            for label, value in zip(
                ["p50", "p95", "p99", "p995", "p999"],
                values
            ):
                item[f"{model}_{label}"] = value

        results.append(item)

    output = ROOT / "docs/anomaly_detection/monthly_test_score_drift.csv"

    with open(output, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=list(results[0].keys())
        )
        writer.writeheader()
        writer.writerows(results)

    print("\nMONTHLY SCORE DRIFT AUDIT")
    for row in results:
        print(row)

    print("\nReport saved:", output)

finally:
    spark.stop()
