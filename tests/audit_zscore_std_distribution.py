import json
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window, functions as F

spark = (
    SparkSession.builder
    .appName("Phase3ZScoreDistributionAudit")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

try:
    source = "/home/jovyan/lakehouse/silver/market_features"

    df = spark.read.format("delta").load(source).select(
        "symbol", "open_time", "log_return_1m"
    )

    results = {}

    for minutes in [5, 15, 60]:
        w = (
            Window.partitionBy("symbol")
            .orderBy("open_time")
            .rowsBetween(-minutes, -1)
        )

        std = F.col("baseline_std")

        analyzed = (
            df
            .withColumn(
                "baseline_count",
                F.count("log_return_1m").over(w)
            )
            .withColumn(
                "baseline_std",
                F.stddev_samp("log_return_1m").over(w)
            )
            .filter(F.col("baseline_count") == minutes)
        )

        summary = (
            analyzed.groupBy("symbol")
            .agg(
                F.count("*").alias("complete_windows"),

                F.sum(
                    F.when(std == 0, 1).otherwise(0)
                ).alias("zero_std_windows"),

                F.sum(
                    F.when(std > 0, 1).otherwise(0)
                ).alias("positive_std_windows"),

                F.sum(
                    F.when(
                        (std > 0) & (std < 1e-8), 1
                    ).otherwise(0)
                ).alias("below_1e_8"),

                F.sum(
                    F.when(
                        (std > 0) & (std < 1e-7), 1
                    ).otherwise(0)
                ).alias("below_1e_7"),

                F.sum(
                    F.when(
                        (std > 0) & (std < 1e-6), 1
                    ).otherwise(0)
                ).alias("below_1e_6"),

                F.min(
                    F.when(std > 0, std)
                ).alias("minimum_positive_std"),

                F.max(std).alias("maximum_std"),

                F.percentile_approx(
                    F.when(std > 0, std),
                    [0.01, 0.05, 0.25, 0.50, 0.75, 0.95, 0.99],
                    10000
                ).alias("positive_std_percentiles")
            )
        )

        for row in summary.collect():
            item = row.asDict(recursive=True)
            symbol = item.pop("symbol")
            results.setdefault(symbol, {})[f"{minutes}m"] = item

            print(f"\n{symbol} | {minutes}m")
            print(json.dumps(item, indent=2, default=str))

    report = {
        "phase": 3,
        "audit": "zscore_standard_deviation_distribution",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "thresholds_are_diagnostic_only": True,
        "results": results
    }

    output = Path(
        "/home/jovyan/work/docs/feature_engineering/"
        "zscore_std_distribution_audit.json"
    )

    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2, default=str))

    print("\nREPORT:", output)
    print("ZSCORE_DISTRIBUTION_AUDIT_COMPLETED")

finally:
    spark.stop()
