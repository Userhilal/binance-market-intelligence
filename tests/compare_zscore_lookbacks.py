import json
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("ZScoreLookbackComparison")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    df = spark.read.format("delta").load(
        "/home/jovyan/lakehouse/silver/market_features"
    )

    required = [
        "symbol", "open_time_us", "log_return_1m",
        "return_zscore_5m", "close",
        "base_volume", "trade_count"
    ]

    missing = [c for c in required if c not in df.columns]

    if missing:
        raise ValueError(f"Missing columns: {missing}")

    results = {}

    for n in [5, 20, 60]:

        w = (
            Window.partitionBy("symbol")
            .orderBy("open_time_us")
            .rowsBetween(-n, -1)
        )

        data = (
            df.withColumn(
                "_count",
                F.count("log_return_1m").over(w)
            )
            .withColumn(
                "_mean",
                F.avg("log_return_1m").over(w)
            )
            .withColumn(
                "_std",
                F.stddev_samp("log_return_1m").over(w)
            )
            .withColumn(
                "_min_close",
                F.min("close").over(w)
            )
            .withColumn(
                "_max_close",
                F.max("close").over(w)
            )
            .withColumn(
                "_positive_volume",
                F.sum(
                    F.when(F.col("base_volume") > 0, 1)
                    .otherwise(0)
                ).over(w)
            )
            .withColumn(
                "_positive_trades",
                F.sum(
                    F.when(F.col("trade_count") > 0, 1)
                    .otherwise(0)
                ).over(w)
            )
        )

        zero = (
            (F.col("_count") == n)
            & (F.col("_std") == 0)
        )

        insufficient = F.col("_count") < n

        summary = (
            data.groupBy("symbol")
            .agg(
                F.count("*").alias("total_candles"),

                F.sum(
                    F.when(insufficient, 1).otherwise(0)
                ).alias("insufficient_history"),

                F.sum(
                    F.when(zero, 1).otherwise(0)
                ).alias("zero_stddev"),

                F.sum(
                    F.when(
                        zero &
                        (F.abs(
                            F.col("log_return_1m") -
                            F.col("_mean")
                        ) <= 1e-12),
                        1
                    ).otherwise(0)
                ).alias("current_return_matches_mean"),

                F.sum(
                    F.when(
                        zero &
                        (F.abs(
                            F.col("log_return_1m") -
                            F.col("_mean")
                        ) > 1e-12),
                        1
                    ).otherwise(0)
                ).alias("current_return_differs_from_mean"),

                F.sum(
                    F.when(
                        zero &
                        (F.col("_min_close") == F.col("_max_close")),
                        1
                    ).otherwise(0)
                ).alias("flat_close"),

                F.sum(
                    F.when(
                        zero &
                        (F.col("_positive_volume") == n) &
                        (F.col("_positive_trades") == n),
                        1
                    ).otherwise(0)
                ).alias("all_previous_bars_active")
            )
            .orderBy("symbol")
        )

        rows = [r.asDict() for r in summary.collect()]

        results[str(n)] = rows

        print(f"\n========== LOOKBACK {n} MINUTES ==========")

        for row in rows:
            print(json.dumps(row, indent=2))

    report = {
        "investigation": "zscore_lookback_comparison",
        "lookbacks": [5, 20, 60],
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "results": results,
        "status": "COMPLETED"
    }

    output = Path(
        "/home/jovyan/work/docs/feature_engineering/"
        "zscore_lookback_comparison.json"
    )

    output.write_text(json.dumps(report, indent=2))

    print("\nREPORT:", output)
    print("LOOKBACK_COMPARISON_COMPLETED")

finally:
    spark.stop()
