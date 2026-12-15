
#!/usr/bin/env python3
"""
Phase 4 - Step 4.5
Training-only volatility distribution audit.

Read-only analysis:
- BTCUSDT and ETHUSDT
- Training split only
- volatility_60m distribution
- Candidate volatility floor sensitivity
"""

import csv
import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROOT = Path("/home/jovyan/work")
CONFIG_PATH = ROOT / "config" / "anomaly_detection.json"

REPORT_DIR = ROOT / "docs" / "feature_engineering"
CSV_PATH = REPORT_DIR / "training_volatility_distribution.csv"
JSON_PATH = REPORT_DIR / "training_volatility_distribution.json"

PERCENTILES = [
    0.001, 0.01, 0.05, 0.10, 0.25,
    0.50, 0.75, 0.90, 0.95, 0.99, 0.999
]

PERCENTILE_NAMES = [
    "p0_1", "p1", "p5", "p10", "p25",
    "p50", "p75", "p90", "p95", "p99", "p99_9"
]

CANDIDATE_FLOORS = [
    1e-6,
    1e-5,
    5e-5,
    1e-4
]


def main():

    with CONFIG_PATH.open(encoding="utf-8") as f:
        config = json.load(f)

    spark = (
        SparkSession.builder
        .appName("TrainingVolatilityDistributionAudit")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print("=" * 70)
        print("TRAINING-ONLY VOLATILITY DISTRIBUTION AUDIT")
        print("=" * 70)

        df = (
            spark.read
            .format("delta")
            .load(config["prepared_delta_path"])
        )

        required = {
            "symbol",
            "split",
            "volatility_60m"
        }

        missing = required - set(df.columns)

        if missing:
            raise RuntimeError(
                f"Missing columns: {sorted(missing)}"
            )

        results = []

        for symbol in config["symbols"]:

            print(f"\nAnalyzing {symbol}...")

            train = df.filter(
                (F.col("symbol") == symbol)
                & (F.col("split") == "train")
            )

            total_rows = train.count()

            volatility = (
                train.select(
                    F.col("volatility_60m")
                    .cast("double")
                    .alias("std")
                )
            )

            valid_condition = (
                F.col("std").isNotNull()
                & ~F.isnan("std")
                & (F.col("std") > 0)
                & ~F.col("std").isin(
                    float("inf"),
                    float("-inf")
                )
            )

            valid = volatility.filter(valid_condition).cache()

            valid_rows = valid.count()
            invalid_rows = total_rows - valid_rows

            if valid_rows == 0:
                raise RuntimeError(
                    f"No valid training volatility values for {symbol}"
                )

            stats = (
                valid.agg(
                    F.min("std").alias("minimum"),
                    F.max("std").alias("maximum"),
                    F.avg("std").alias("mean"),
                    F.stddev_samp("std").alias("stddev")
                )
                .first()
                .asDict()
            )

            quantile_values = valid.approxQuantile(
                "std",
                PERCENTILES,
                0.0001
            )

            row = {
                "symbol": symbol,
                "train_rows": total_rows,
                "valid_positive_rows": valid_rows,
                "invalid_or_zero_rows": invalid_rows,
                "minimum_positive_std": stats["minimum"],
                "maximum_positive_std": stats["maximum"],
                "mean_std": stats["mean"],
                "stddev_of_volatility": stats["stddev"]
            }

            for name, value in zip(
                PERCENTILE_NAMES,
                quantile_values
            ):
                row[name] = value

            # Candidate floor impact on training observations.
            for floor in CANDIDATE_FLOORS:

                count = valid.filter(
                    F.col("std") < floor
                ).count()

                tag = f"{floor:.0e}"

                row[f"count_below_{tag}"] = count

                row[f"pct_below_{tag}"] = (
                    count / valid_rows * 100
                )

            results.append(row)

            print(f"Training rows: {total_rows}")
            print(f"Valid positive values: {valid_rows}")
            print(f"Invalid or zero values: {invalid_rows}")

            valid.unpersist()

        # Export CSV.
        REPORT_DIR.mkdir(parents=True, exist_ok=True)

        with CSV_PATH.open(
            "w",
            newline="",
            encoding="utf-8"
        ) as f:

            writer = csv.DictWriter(
                f,
                fieldnames=list(results[0].keys())
            )

            writer.writeheader()
            writer.writerows(results)

        # Export JSON.
        report = {
            "phase": "Phase 4 - Training-only volatility distribution",
            "source": config["prepared_delta_path"],
            "split_used": "train",
            "feature": "volatility_60m",
            "symbols": config["symbols"],
            "percentile_relative_error": 0.0001,
            "candidate_floors": CANDIDATE_FLOORS,
            "floor_policy": (
                "Diagnostic only. No floor is applied or selected."
            ),
            "results": results
        }

        with JSON_PATH.open(
            "w",
            encoding="utf-8"
        ) as f:

            json.dump(
                report,
                f,
                indent=2
            )

        print("\n" + "=" * 70)
        print("AUDIT COMPLETED SUCCESSFULLY")
        print("=" * 70)

        print(f"\nCSV:  {CSV_PATH}")
        print(f"JSON: {JSON_PATH}")

        for row in results:

            print(f"\n===== {row['symbol']} =====")

            for key, value in row.items():
                print(f"{key}: {value}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
