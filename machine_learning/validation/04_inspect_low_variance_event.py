
from pathlib import Path
import json

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[2]

with (ROOT / "config" / "anomaly_detection.json").open(
    encoding="utf-8"
) as f:
    config = json.load(f)

spark = (
    SparkSession.builder
    .appName("InspectBTC60MinuteLowVariance")
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    df = (
        spark.read.format("delta")
        .load(config["feature_delta_path"])
        .withColumn("_ts", F.to_timestamp("open_time"))
    )

    event_time = F.to_timestamp(
        F.lit("2026-08-16 09:34:00")
    )

    start_time = F.to_timestamp(
        F.lit("2026-08-16 08:34:00")
    )

    prior = (
        df.filter(F.col("symbol") == "BTCUSDT")
        .filter(F.col("_ts") >= start_time)
        .filter(F.col("_ts") < event_time)
    )

    print("\n===== PREVIOUS 60 MINUTES SUMMARY =====")

    prior.agg(
        F.count("*").alias("rows"),
        F.countDistinct("close").alias("distinct_closes"),
        F.min("close").alias("minimum_close"),
        F.max("close").alias("maximum_close"),
        F.sum("base_volume").alias("total_base_volume"),
        F.sum("trade_count").alias("total_trades"),
        F.stddev_samp("log_return_1m").alias(
            "recomputed_std"
        ),
        F.min("base_volume").alias("minimum_volume"),
        F.max("base_volume").alias("maximum_volume"),
    ).show(truncate=False)

    print("\n===== EVENT CANDLE =====")

    event = df.filter(
        (F.col("symbol") == "BTCUSDT")
        & (F.col("_ts") == event_time)
    )

    event_columns = [
        c for c in [
            "open_time", "open", "high", "low", "close",
            "base_volume", "quote_volume", "trade_count",
            "log_return_1m", "volatility_60m",
            "return_zscore_60m"
        ]
        if c in df.columns
    ]

    event.select(*event_columns).show(
        truncate=False
    )

    print("\n===== PREVIOUS 60 CANDLES =====")

    prior.select(*event_columns).orderBy(
        "open_time"
    ).show(65, truncate=False)

    print("\n===== TRAINING-ONLY VOLATILITY DISTRIBUTION =====")

    train_end = F.to_timestamp(
        F.lit("2026-08-13 12:18:00")
    )

    for symbol in ["BTCUSDT", "ETHUSDT"]:

        train = (
            df.filter(F.col("symbol") == symbol)
            .filter(F.col("_ts") <= train_end)
            .filter(F.col("volatility_60m") > 0)
        )

        print(f"\n{symbol}")

        train.agg(
            F.count("*").alias("training_rows"),
            F.expr(
                "percentile_approx("
                "volatility_60m, "
                "array(0.001, 0.01, 0.05, 0.10), "
                "10000)"
            ).alias("std_quantiles")
        ).show(truncate=False)

finally:
    spark.stop()