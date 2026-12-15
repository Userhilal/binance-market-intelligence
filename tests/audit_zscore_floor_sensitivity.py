import json
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window, functions as F

spark = (
    SparkSession.builder
    .appName("Phase3ZScoreFloorSensitivity")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

SOURCE = "/home/jovyan/lakehouse/silver/market_features"

FLOORS = [1e-7, 5e-7, 1e-6, 2e-6, 5e-6]
THRESHOLDS = [10, 20, 100]

try:
    df = spark.read.format("delta").load(SOURCE).select(
        "symbol", "open_time", "log_return_1m"
    )

    results = {}

    for minutes in [5, 15, 60]:

        window = (
            Window.partitionBy("symbol")
            .orderBy("open_time")
            .rowsBetween(-minutes, -1)
        )

        base = (
            df
            .withColumn(
                "baseline_count",
                F.count("log_return_1m").over(window)
            )
            .withColumn(
                "baseline_mean",
                F.avg("log_return_1m").over(window)
            )
            .withColumn(
                "baseline_std",
                F.stddev_samp("log_return_1m").over(window)
            )
            .filter(
                (F.col("baseline_count") == minutes)
                & F.col("log_return_1m").isNotNull()
            )
            .withColumn(
                "raw_zscore",
                F.when(
                    F.col("baseline_std") > 0,
                    (F.col("log_return_1m")
                     - F.col("baseline_mean"))
                    / F.col("baseline_std")
                )
            )
        )

        for floor in FLOORS:

            tested = base.withColumn(
                "adjusted_zscore",
                F.when(
                    F.col("baseline_std") > 0,
                    (
                        F.col("log_return_1m")
                        - F.col("baseline_mean")
                    ) / F.greatest(
                        F.col("baseline_std"),
                        F.lit(floor)
                    )
                )
            )

            metrics = [
                F.count("*").alias("complete_windows"),

                F.sum(
                    F.when(F.col("baseline_std") == 0, 1)
                    .otherwise(0)
                ).alias("zero_std_windows"),

                F.sum(
                    F.when(
                        (F.col("baseline_std") > 0)
                        & (F.col("baseline_std") < floor),
                        1
                    ).otherwise(0)
                ).alias("floor_affected_windows"),

                F.max(
                    F.abs("raw_zscore")
                ).alias("raw_max_abs_zscore"),

                F.max(
                    F.abs("adjusted_zscore")
                ).alias("adjusted_max_abs_zscore"),
            ]

            for threshold in THRESHOLDS:

                metrics.extend([
                    F.sum(
                        F.when(
                            F.abs("raw_zscore") > threshold, 1
                        ).otherwise(0)
                    ).alias(f"raw_gt_{threshold}"),

                    F.sum(
                        F.when(
                            F.abs("adjusted_zscore") > threshold, 1
                        ).otherwise(0)
                    ).alias(f"adjusted_gt_{threshold}")
                ])

            summaries = tested.groupBy("symbol").agg(*metrics)

            for row in summaries.collect():

                symbol = row["symbol"]

                results.setdefault(
                    f"{minutes}m", {}
                ).setdefault(symbol, {})[str(floor)] = (
                    row.asDict(recursive=True)
                )

                print(
                    f"\n{symbol} | {minutes}m | floor={floor}"
                )

                print(
                    json.dumps(
                        row.asDict(recursive=True),
                        indent=2,
                        default=str
                    )
                )

    report = {
        "phase": 3,
        "audit": "zscore_floor_sensitivity",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source": SOURCE,
        "candidate_floors": FLOORS,
        "thresholds": THRESHOLDS,
        "zero_std_policy": "Keep Z-score null",
        "source_data_modified": False,
        "results": results
    }

    output = Path(
        "/home/jovyan/work/docs/feature_engineering/"
        "zscore_floor_sensitivity.json"
    )

    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2, default=str))

    print("\nREPORT:", output)
    print("ZSCORE_FLOOR_SENSITIVITY_COMPLETED")

finally:
    spark.stop()
