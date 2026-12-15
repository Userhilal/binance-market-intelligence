import json
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window, functions as F

spark = (
    SparkSession.builder
    .appName("Phase3ExtremeZScoreAudit")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    path = "/home/jovyan/lakehouse/silver/market_features"
    df = spark.read.format("delta").load(path)

    required = [
        "symbol", "open_time", "open_time_us",
        "open", "high", "low", "close",
        "base_volume", "trade_count", "log_return_1m"
    ]

    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"Missing columns: {missing}")

    results = {}

    for minutes in [5, 15, 60]:

        stored = f"return_zscore_{minutes}m"

        if stored not in df.columns:
            raise ValueError(f"Missing feature: {stored}")

        w = (
            Window.partitionBy("symbol")
            .orderBy("open_time")
            .rowsBetween(-minutes, -1)
        )

        analyzed = (
            df
            .withColumn(
                "baseline_count",
                F.count("log_return_1m").over(w)
            )
            .withColumn(
                "baseline_mean",
                F.avg("log_return_1m").over(w)
            )
            .withColumn(
                "baseline_std",
                F.stddev_samp("log_return_1m").over(w)
            )
            .withColumn(
                "baseline_min",
                F.min("log_return_1m").over(w)
            )
            .withColumn(
                "baseline_max",
                F.max("log_return_1m").over(w)
            )
            .withColumn(
                "recomputed_zscore",
                F.when(
                    (F.col("baseline_count") == minutes)
                    & (F.col("baseline_std") > 0)
                    & F.col("log_return_1m").isNotNull(),
                    (
                        F.col("log_return_1m")
                        - F.col("baseline_mean")
                    ) / F.col("baseline_std")
                )
            )
            .withColumn(
                "stored_zscore",
                F.col(stored)
            )
            .withColumn(
                "absolute_zscore",
                F.abs(F.col(stored))
            )
            .filter(F.col(stored).isNotNull())
        )

        ranking = (
            Window.partitionBy("symbol")
            .orderBy(
                F.desc("absolute_zscore"),
                F.asc("open_time")
            )
        )

        top = (
            analyzed
            .withColumn("_rank", F.row_number().over(ranking))
            .filter(F.col("_rank") <= 10)
            .select(
                "symbol",
                "open_time",
                "open_time_us",
                "open", "high", "low", "close",
                "base_volume", "trade_count",
                "log_return_1m",
                "baseline_count",
                "baseline_mean",
                "baseline_std",
                "baseline_min",
                "baseline_max",
                "stored_zscore",
                "recomputed_zscore",
                "absolute_zscore",
                F.abs(
                    F.col("stored_zscore")
                    - F.col("recomputed_zscore")
                ).alias("recomputation_difference")
            )
            .orderBy("symbol", F.desc("absolute_zscore"))
        )

        rows = [r.asDict(recursive=True) for r in top.collect()]
        results[f"{minutes}m"] = rows

        print(f"\n========== WINDOW {minutes}m ==========")

        for r in rows:
            print(
                r["symbol"],
                "time=", r["open_time"],
                "Z=", r["stored_zscore"],
                "std=", r["baseline_std"],
                "return=", r["log_return_1m"],
                "difference=", r["recomputation_difference"]
            )

    report = {
        "phase": 3,
        "audit": "extreme_zscore_events",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source": path,
        "method": "Top 10 absolute Z-scores per symbol and window",
        "windows": results
    }

    output = Path(
        "/home/jovyan/work/docs/feature_engineering/"
        "zscore_extreme_cases.json"
    )

    output.parent.mkdir(parents=True, exist_ok=True)

    output.write_text(
        json.dumps(report, indent=2, default=str)
    )

    total = sum(len(v) for v in results.values())

    print("\nTOTAL EVENTS:", total)
    print("REPORT:", output)
    print("EXTREME_ZSCORE_AUDIT_COMPLETED")

finally:
    spark.stop()
