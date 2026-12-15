from pathlib import Path
from datetime import datetime, timezone
import json

from pyspark.sql import SparkSession, functions as F, Window

spark = (
    SparkSession.builder
    .appName("ReturnZScore5mInvestigation")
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

    w = (
        Window.partitionBy("symbol")
        .orderBy("open_time_us")
        .rowsBetween(-5, -1)
    )

    diagnosed = (
        df.withColumn(
            "_history_count",
            F.count("log_return_1m").over(w)
        )
        .withColumn(
            "_history_mean",
            F.avg("log_return_1m").over(w)
        )
        .withColumn(
            "_std_samp",
            F.stddev_samp("log_return_1m").over(w)
        )
        .withColumn(
            "_std_pop",
            F.stddev_pop("log_return_1m").over(w)
        )
        .withColumn(
            "_history_min",
            F.min("log_return_1m").over(w)
        )
        .withColumn(
            "_history_max",
            F.max("log_return_1m").over(w)
        )
        .withColumn(
            "_history_values",
            F.collect_list("log_return_1m").over(w)
        )
    )

    reason = (
        F.when(
            F.col("_history_count") < 5,
            "INSUFFICIENT_HISTORY"
        )
        .when(
            F.col("log_return_1m").isNull(),
            "CURRENT_RETURN_NULL"
        )
        .when(
            F.isnan("log_return_1m"),
            "CURRENT_RETURN_NAN"
        )
        .when(
            F.col("_std_samp").isNull(),
            "STDDEV_NULL"
        )
        .when(
            F.isnan("_std_samp"),
            "STDDEV_NAN"
        )
        .when(
            F.col("_std_samp") == 0,
            "ZERO_STDDEV"
        )
        .otherwise("OTHER_NULL")
    )

    nulls = (
        diagnosed
        .filter(F.col("return_zscore_5m").isNull())
        .withColumn("reason", reason)
    )

    print("\n========== NULL REASONS ==========")

    counts = (
        nulls.groupBy("symbol", "reason")
        .count()
        .orderBy("symbol", "reason")
        .collect()
    )

    summary = {}

    for row in counts:
        symbol = row["symbol"]
        reason_name = row["reason"]
        count = row["count"]

        summary.setdefault(symbol, {})[reason_name] = count

        print(f"{symbol} | {reason_name}: {count}")

    sample_window = (
        Window.partitionBy("symbol", "reason")
        .orderBy("open_time_us")
    )

    samples = (
        nulls
        .withColumn("_rn", F.row_number().over(sample_window))
        .filter(F.col("_rn") <= 8)
        .select(
            "symbol",
            "open_time_us",
            "reason",
            "log_return_1m",
            "_history_count",
            "_history_mean",
            "_std_samp",
            "_std_pop",
            "_history_min",
            "_history_max",
            "_history_values"
        )
        .collect()
    )

    details = []

    print("\n========== EXAMPLES ==========")

    for r in samples:
        timestamp = datetime.fromtimestamp(
            r["open_time_us"] / 1_000_000,
            timezone.utc
        ).isoformat()

        history = [
            float(v) for v in r["_history_values"]
        ]

        item = {
            "symbol": r["symbol"],
            "timestamp_utc": timestamp,
            "reason": r["reason"],
            "current_return": r["log_return_1m"],
            "history_count": r["_history_count"],
            "previous_5_returns": history,
            "history_mean": r["_history_mean"],
            "sample_stddev": r["_std_samp"],
            "population_stddev": r["_std_pop"],
            "history_min": r["_history_min"],
            "history_max": r["_history_max"]
        }

        details.append(item)

        print(json.dumps(item, indent=2))

    report = {
        "feature": "return_zscore_5m",
        "reason_counts": summary,
        "examples": details,
        "status": "DIAGNOSTIC_COMPLETED"
    }

    output = Path(
        "/home/jovyan/work/docs/feature_engineering/"
        "return_zscore_5m_investigation.json"
    )

    output.write_text(json.dumps(report, indent=2))

    print("\nREPORT:", output)
    print("RETURN_ZSCORE_INVESTIGATION_COMPLETED")

finally:
    spark.stop()
