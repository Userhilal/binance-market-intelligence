"""Reproducible pairwise alert-overlap audit for Binance anomaly detectors.

Reads the scored Gold Delta table without modifying it and writes a CSV report.
Run this script with spark-submit from the Spark container.
"""

from __future__ import annotations

import csv
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def count_where(condition):
    """Count rows satisfying a Spark SQL condition."""
    return F.sum(F.when(condition, F.lit(1)).otherwise(F.lit(0))).cast("long")


def main() -> None:
    project_root = Path(__file__).resolve().parents[2]
    config_path = project_root / "config" / "anomaly_detection.json"

    if not config_path.is_file():
        raise FileNotFoundError(f"Configuration file not found: {config_path}")

    with config_path.open("r", encoding="utf-8") as handle:
        config = json.load(handle)

    scored_delta_path = config["scored_delta_path"]
    report_dir = Path(
        config.get(
            "report_dir",
            str(project_root / "docs" / "anomaly_detection"),
        )
    )
    output_path = report_dir / "alert_overlap_matrix.csv"

    spark = (
        SparkSession.builder
        .appName("BinanceAlertOverlapAudit")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        df = spark.read.format("delta").load(scored_delta_path)

        required_columns = {
            "symbol",
            "split",
            "iforest_alert",
            "kmeans_alert",
            "rule_alert",
        }
        missing_columns = sorted(required_columns.difference(df.columns))
        if missing_columns:
            raise ValueError(
                "Scored Delta table is missing required columns: "
                + ", ".join(missing_columns)
            )

        # Reject malformed non-null flags rather than silently treating them
        # as normal observations. Null flags are handled as 0, matching the
        # original overlap audit convention.
        invalid_conditions = []
        for source_column in (
            "iforest_alert",
            "kmeans_alert",
            "rule_alert",
        ):
            casted = F.col(source_column).cast("int")
            invalid_conditions.append(
                F.col(source_column).isNotNull()
                & (casted.isNull() | (~casted.isin(0, 1)))
            )

        invalid_condition = invalid_conditions[0]
        for condition in invalid_conditions[1:]:
            invalid_condition = invalid_condition | condition

        invalid_flag_rows = df.filter(invalid_condition).limit(1).count()
        if invalid_flag_rows:
            raise ValueError(
                "At least one non-null detector flag is not binary (0 or 1)."
            )

        df = (
            df
            .withColumn(
                "_iforest",
                F.coalesce(F.col("iforest_alert").cast("int"), F.lit(0)),
            )
            .withColumn(
                "_kmeans",
                F.coalesce(F.col("kmeans_alert").cast("int"), F.lit(0)),
            )
            .withColumn(
                "_rule",
                F.coalesce(F.col("rule_alert").cast("int"), F.lit(0)),
            )
        )

        iforest = F.col("_iforest") == 1
        kmeans = F.col("_kmeans") == 1
        rule = F.col("_rule") == 1

        aggregations = [
            F.count(F.lit(1)).cast("long").alias("rows"),
            count_where(iforest).alias("iforest_alerts"),
            count_where(kmeans).alias("kmeans_alerts"),
            count_where(rule).alias("rule_alerts"),
            count_where(iforest & ~kmeans & ~rule).alias("iforest_only"),
            count_where(kmeans & ~iforest & ~rule).alias("kmeans_only"),
            count_where(rule & ~iforest & ~kmeans).alias("rule_only"),
            count_where(iforest & kmeans & rule).alias("all_three"),
            count_where(iforest | kmeans | rule).alias(
                "any_detector_alerts"
            ),
            F.round(
                F.avg((iforest | kmeans | rule).cast("double")) * 100,
                6,
            ).alias("any_detector_rate_pct"),
        ]

        pairs = {
            "iforest_kmeans": (iforest, kmeans),
            "iforest_rule": (iforest, rule),
            "kmeans_rule": (kmeans, rule),
        }

        for pair_name, (left, right) in pairs.items():
            aggregations.extend(
                [
                    count_where(left & right).alias(
                        f"{pair_name}_intersection"
                    ),
                    count_where(left | right).alias(
                        f"{pair_name}_union"
                    ),
                ]
            )

        summary = df.groupBy("symbol", "split").agg(*aggregations)

        for pair_name in pairs:
            intersection_column = F.col(
                f"{pair_name}_intersection"
            )
            union_column = F.col(f"{pair_name}_union")
            summary = summary.withColumn(
                f"{pair_name}_jaccard",
                F.when(
                    union_column > 0,
                    F.round(intersection_column / union_column, 8),
                ),
            )

        split_order = (
            F.when(F.col("split") == "train", 1)
            .when(F.col("split") == "validation", 2)
            .when(F.col("split") == "test", 3)
            .otherwise(99)
        )
        summary = summary.orderBy("symbol", split_order)

        result_rows = [row.asDict(recursive=True) for row in summary.collect()]

        expected_symbols = config.get("symbols", ["BTCUSDT", "ETHUSDT"])
        expected_splits = ["train", "validation", "test"]
        expected_groups = {
            (symbol, split)
            for symbol in expected_symbols
            for split in expected_splits
        }
        actual_groups = {
            (row["symbol"], row["split"]) for row in result_rows
        }

        if actual_groups != expected_groups:
            missing = sorted(expected_groups - actual_groups)
            unexpected = sorted(actual_groups - expected_groups)
            raise ValueError(
                "Unexpected symbol/split groups. "
                f"Missing={missing}; unexpected={unexpected}"
            )

        if not result_rows:
            raise ValueError("No scored rows were found in the Delta table.")

        report_dir.mkdir(parents=True, exist_ok=True)
        fieldnames = list(result_rows[0].keys())

        with output_path.open(
            "w",
            encoding="utf-8-sig",
            newline="",
        ) as handle:
            writer = csv.DictWriter(handle, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(result_rows)

        print("\n===== ALERT OVERLAP AUDIT =====")
        summary.show(20, truncate=False)
        print(f"Scored Delta (read-only): {scored_delta_path}")
        print(f"Rows audited: {sum(int(row['rows']) for row in result_rows):,}")
        print(f"CSV report written: {output_path}")
        print("ALERT_OVERLAP_AUDIT_COMPLETED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
