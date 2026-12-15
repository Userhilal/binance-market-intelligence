
from pathlib import Path
import csv

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from functools import reduce
from operator import and_

ROOT = Path("/home/jovyan/work")

SOURCE = "/home/jovyan/lakehouse/silver/market_features"

REPORT_DIR = ROOT / "docs" / "feature_engineering"

FLOORS = [0.0, 0.000001, 0.00001, 0.00005, 0.0001]

BASE_FEATURES = [
    "log_return_1m", "abs_log_return",
    "volume_change_1m", "trades_change_1m",
    "taker_buy_ratio", "hour_sin", "hour_cos",
    "volatility_5m", "volatility_15m",
    "volatility_60m", "return_zscore_60m",
    "volume_zscore_5m", "volume_zscore_15m",
    "volume_zscore_60m", "trades_zscore_5m",
    "trades_zscore_15m", "trades_zscore_60m",
]

spark = (
    SparkSession.builder
    .appName("VolatilityFloorSensitivityAudit")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    df = (
        spark.read.format("delta")
        .load(SOURCE)
        .filter(F.col("symbol").isin("BTCUSDT", "ETHUSDT"))
    )

    # Recompute the historical 60-minute statistics.
    window = (
        Window.partitionBy("symbol")
        .orderBy("open_time")
        .rowsBetween(-60, -1)
    )

    df = (
        df
        .withColumn(
            "_past_count",
            F.count("log_return_1m").over(window)
        )
        .withColumn(
            "_past_mean",
            F.avg("log_return_1m").over(window)
        )
        .withColumn(
            "_past_std",
            F.stddev_samp("log_return_1m").over(window)
        )
    )

    # Apply the same strict finite/non-null policy.
    valid = []

    for column in BASE_FEATURES:
        value = F.col(column).cast("double")

        valid.append(
            value.isNotNull()
            & ~F.isnan(value)
            & ~value.isin(float("inf"), float("-inf"))
        )

    df = df.filter(reduce(and_, valid))

    # Reproduce chronological splits.
    bounds = (
        df.groupBy("symbol")
        .agg(
            F.min("open_time_us").alias("_min_us"),
            F.max("open_time_us").alias("_max_us")
        )
    )

    df = df.join(bounds, "symbol")

    duration = (
        F.col("_max_us") - F.col("_min_us") + 60_000_000
    )

    train_cut = (
        F.col("_min_us") + (duration * 0.70).cast("long")
    )

    validation_cut = (
        F.col("_min_us") + (duration * 0.85).cast("long")
    )

    df = df.withColumn(
        "split",
        F.when(F.col("open_time_us") < train_cut, "train")
        .when(
            F.col("open_time_us") < validation_cut,
            "validation"
        )
        .otherwise("test")
    )

    # Original rule signals.
    original_z = F.col("return_zscore_60m")

    volume_signal = (
        F.greatest(
            F.col("volume_zscore_15m"),
            F.col("volume_zscore_60m")
        ) >= 4.0
    )

    activity_signal = (
        F.greatest(
            F.col("trades_zscore_15m"),
            F.col("trades_zscore_60m")
        ) >= 4.0
    )

    original_price = F.abs(original_z) >= 4.0

    original_score = (
        original_price.cast("int")
        + volume_signal.cast("int")
        + activity_signal.cast("int")
    )

    df = df.withColumn(
        "_original_alert",
        (
            (original_score >= 2)
            | (F.abs(original_z) >= 8.0)
        ).cast("int")
    )

    # Test every candidate volatility floor.
    expanded = df.withColumn(
        "floor",
        F.explode(
            F.array(*[F.lit(x) for x in FLOORS])
        )
    )

    adjusted_z = F.when(
        F.col("floor") == 0,
        original_z
    ).otherwise(
        (
            F.col("log_return_1m")
            - F.col("_past_mean")
        ) / F.greatest(
            F.col("_past_std"),
            F.col("floor")
        )
    )

    expanded = expanded.withColumn(
        "_adjusted_z",
        adjusted_z
    )

    adjusted_price = F.abs(F.col("_adjusted_z")) >= 4.0

    adjusted_score = (
        adjusted_price.cast("int")
        + volume_signal.cast("int")
        + activity_signal.cast("int")
    )

    expanded = (
        expanded
        .withColumn(
            "_adjusted_score",
            adjusted_score
        )
        .withColumn(
            "_candidate_alert",
            (
                (adjusted_score >= 2)
                | (F.abs(F.col("_adjusted_z")) >= 8.0)
            ).cast("int")
        )
    )

    # Compare alert counts across symbols and splits.
    summary = (
        expanded
        .groupBy("symbol", "split", "floor")
        .agg(
            F.count("*").alias("row_count"),

            F.sum("_original_alert").alias(
                "original_alerts"
            ),

            F.sum("_candidate_alert").alias(
                "adjusted_alerts"
            ),

            F.sum(
                F.when(
                    (F.col("_original_alert") == 1)
                    & (F.col("_candidate_alert") == 0),
                    1
                ).otherwise(0)
            ).alias("suppressed_alerts"),

            F.sum(
                F.when(
                    (F.col("_original_alert") == 0)
                    & (F.col("_candidate_alert") == 1),
                    1
                ).otherwise(0)
            ).alias("new_alerts"),

            F.sum(
                F.when(adjusted_price, 1).otherwise(0)
            ).alias("adjusted_price_signals")
        )
        .orderBy("symbol", "split", "floor")
    )

    print("\n===== VOLATILITY FLOOR SENSITIVITY =====")
    summary.show(100, truncate=False)

    # Inspect the specific event and its early warning.
    event = (
        expanded
        .filter(
            (F.col("symbol") == "BTCUSDT")
            & (F.col("open_time") >= F.to_timestamp(
                F.lit("2026-08-16 09:33:00")
            ))
            & (F.col("open_time") <= F.to_timestamp(
                F.lit("2026-08-16 09:34:00")
            ))
        )
        .select(
            "symbol",
            "open_time",
            "floor",
            "return_zscore_60m",
            "_adjusted_z",
            "_original_alert",
            "_candidate_alert",
            "_adjusted_score"
        )
        .orderBy("open_time", "floor")
    )

    print("\n===== EVENT-LEVEL COMPARISON =====")
    event.show(30, truncate=False)

    REPORT_DIR.mkdir(parents=True, exist_ok=True)

    def save_csv(dataframe, filename):
        rows = [
            row.asDict(recursive=True)
            for row in dataframe.collect()
        ]

        if rows:
            with (REPORT_DIR / filename).open(
                "w", newline="", encoding="utf-8"
            ) as handle:
                writer = csv.DictWriter(
                    handle,
                    fieldnames=list(rows[0].keys())
                )
                writer.writeheader()
                writer.writerows(rows)

    save_csv(
        summary,
        "volatility_floor_sensitivity.csv"
    )

    save_csv(
        event,
        "volatility_floor_event_comparison.csv"
    )

    print("\nSensitivity audit completed successfully.")

finally:
    spark.stop()
