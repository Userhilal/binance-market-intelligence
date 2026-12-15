from pathlib import Path
from datetime import datetime, timezone
import json

from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder
    .appName("FeatureNullDiagnosis")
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

    features = [
        "simple_return_1m",
        "log_return_1m",
        "abs_log_return",
        "volume_change_1m",
        "trades_change_1m",
        "taker_buy_ratio",
        "hour_utc",
        "hour_sin",
        "hour_cos",
    ]

    for n in (5, 15, 60):
        features.extend([
            f"volatility_{n}m",
            f"return_zscore_{n}m",
            f"volume_zscore_{n}m",
            f"trades_zscore_{n}m",
        ])

    metrics = []

    for c in features:
        metrics.extend([
            F.sum(F.when(F.col(c).isNull(), 1).otherwise(0))
                .alias(f"{c}_count"),
            F.min(F.when(F.col(c).isNull(), F.col("open_time_us")))
                .alias(f"{c}_first"),
            F.max(F.when(F.col(c).isNull(), F.col("open_time_us")))
                .alias(f"{c}_last"),
        ])

    results = df.groupBy("symbol").agg(*metrics).collect()

    report = {}

    for row in results:
        data = row.asDict()
        symbol = data["symbol"]
        report[symbol] = {}

        print(f"\n========== {symbol} ==========")

        for c in features:
            count = int(data[f"{c}_count"] or 0)

            if count:
                first = data[f"{c}_first"]
                last = data[f"{c}_last"]

                first_iso = datetime.fromtimestamp(
                    first / 1_000_000, timezone.utc
                ).isoformat()

                last_iso = datetime.fromtimestamp(
                    last / 1_000_000, timezone.utc
                ).isoformat()

                report[symbol][c] = {
                    "null_count": count,
                    "first_null_utc": first_iso,
                    "last_null_utc": last_iso
                }

                print(
                    f"{c}: {count} NULL | "
                    f"FIRST={first_iso} | LAST={last_iso}"
                )

    output = Path(
        "/home/jovyan/work/docs/feature_engineering/"
        "feature_null_diagnostic.json"
    )

    output.write_text(json.dumps(report, indent=2))

    print("\nREPORT:", output)
    print("NULL_DIAGNOSTIC_COMPLETED")

finally:
    spark.stop()
