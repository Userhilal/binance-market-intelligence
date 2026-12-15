#!/usr/bin/env python3
"""
Inspect two extreme BTCUSDT events in the engineered Delta dataset.

Events:
- 2026-01-24 13:59 UTC
- 2026-01-11 08:56 UTC

Recomputes 1m log returns and 5m/15m/60m rolling statistics,
then compares them with the stored feature columns.

Important: filter on open_time_us (BIGINT, microseconds), not open_time
(TIMESTAMP).
"""

import math
from calendar import timegm
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


# ============================================================
# CONFIGURATION
# ============================================================

DELTA_PATH = "/home/jovyan/lakehouse/silver/market_features"
SYMBOL = "BTCUSDT"
WINDOWS = [5, 15, 60]

MINUTE_US = 60 * 1_000_000
NEARBY_MINUTES = 3
LOOKBACK_MINUTES = max(WINDOWS) + 1  # extra row to recompute prior log return

REL_TOL = 1e-7
ABS_TOL = 1e-12

EVENTS = [
    {"label": "2026-01-24 13:59 UTC", "timestamp": "2026-01-24 13:59"},
    {"label": "2026-01-11 08:56 UTC", "timestamp": "2026-01-11 08:56"},
]


# ============================================================
# HELPERS
# ============================================================

def to_epoch_us(timestamp_text: str) -> int:
    """Convert a UTC timestamp (YYYY-MM-DD HH:MM) to Unix microseconds."""
    dt = datetime.strptime(
        timestamp_text, "%Y-%m-%d %H:%M"
    ).replace(tzinfo=timezone.utc)
    return timegm(dt.utctimetuple()) * 1_000_000 + dt.microsecond


def validate_columns(df) -> None:
    required = {
        "symbol", "open_time_us", "open_time",
        "open", "high", "low", "close",
        "base_volume", "quote_volume", "trade_count",
        "taker_buy_ratio", "log_return_1m",
    }

    for minutes in WINDOWS:
        required.update({
            f"volatility_{minutes}m",
            f"return_zscore_{minutes}m",
            f"volume_zscore_{minutes}m",
            f"trades_zscore_{minutes}m",
        })

    missing = sorted(required - set(df.columns))
    if missing:
        raise RuntimeError(
            "Missing required Delta columns: " + ", ".join(missing)
        )


def values_match(stored, recomputed) -> bool:
    if stored is None or recomputed is None:
        return stored is None and recomputed is None

    try:
        a, b = float(stored), float(recomputed)
    except (TypeError, ValueError):
        return stored == recomputed

    if not math.isfinite(a) or not math.isfinite(b):
        return a == b

    return math.isclose(a, b, rel_tol=REL_TOL, abs_tol=ABS_TOL)


def compare_value(name: str, stored, recomputed) -> bool:
    passed = values_match(stored, recomputed)

    if stored is None or recomputed is None:
        print(
            f"{name:<28} stored={str(stored):<18} "
            f"recomputed={str(recomputed):<18} "
            f"{'PASS' if passed else 'MISMATCH'}"
        )
    else:
        difference = abs(float(stored) - float(recomputed))
        print(
            f"{name:<28} stored={float(stored): .12g} "
            f"recomputed={float(recomputed): .12g} "
            f"abs_diff={difference:.3g} "
            f"{'PASS' if passed else 'MISMATCH'}"
        )

    return passed


# ============================================================
# EVENT INSPECTION
# ============================================================

def inspect_event(delta_df, event: dict) -> bool:
    print("\n" + "=" * 78)
    print(f"EVENT: {event['label']}")
    print("=" * 78)

    event_us = to_epoch_us(event["timestamp"])

    # Load 61 minutes before the event through 3 minutes after it.
    # The extra minute lets us recompute the log return of the first
    # observation in the 60-minute historical baseline.
    start_us = event_us - LOOKBACK_MINUTES * MINUTE_US
    end_us = event_us + NEARBY_MINUTES * MINUTE_US

    history = delta_df.filter(
        (F.col("symbol") == SYMBOL)
        & F.col("open_time_us").between(start_us, end_us)
    )

    timestamps = [
        row["open_time_us"]
        for row in history.select("open_time_us")
        .orderBy("open_time_us").collect()
    ]

    expected_rows = LOOKBACK_MINUTES + NEARBY_MINUTES + 1
    continuous = (
        len(timestamps) == expected_rows
        and all(
            timestamps[i] - timestamps[i - 1] == MINUTE_US
            for i in range(1, len(timestamps))
        )
    )

    print(f"History rows: {len(timestamps)} (expected {expected_rows})")
    print(f"Continuous 1-minute history: {'PASS' if continuous else 'CHECK'}")

    if not timestamps:
        print("ERROR: no rows found for this event.")
        return False

    # Recompute log return from close prices.
    order_window = Window.partitionBy("symbol").orderBy("open_time_us")

    history = (
        history
        .withColumn("_previous_close", F.lag("close", 1).over(order_window))
        .withColumn(
            "recomputed_log_return_1m",
            F.when(
                F.col("_previous_close") > 0,
                F.log(F.col("close") / F.col("_previous_close")),
            ),
        )
    )

    # Recompute the same rolling features as the feature-engineering job:
    # rowsBetween(-N, -1) excludes the current candle from its baseline.
    for minutes in WINDOWS:
        rolling = (
            Window.partitionBy("symbol")
            .orderBy("open_time_us")
            .rowsBetween(-minutes, -1)
        )

        ret_count = F.count("recomputed_log_return_1m").over(rolling)
        ret_mean = F.avg("recomputed_log_return_1m").over(rolling)
        ret_std = F.stddev_samp("recomputed_log_return_1m").over(rolling)

        vol_count = F.count("base_volume").over(rolling)
        vol_mean = F.avg("base_volume").over(rolling)
        vol_std = F.stddev_samp("base_volume").over(rolling)

        trades_count = F.count("trade_count").over(rolling)
        trades_mean = F.avg("trade_count").over(rolling)
        trades_std = F.stddev_samp("trade_count").over(rolling)

        history = (
            history
            # Baseline statistics, useful for diagnosing tiny standard deviations.
            .withColumn(f"baseline_return_count_{minutes}m", ret_count)
            .withColumn(f"baseline_return_mean_{minutes}m", ret_mean)
            .withColumn(f"baseline_return_std_{minutes}m", ret_std)
            .withColumn(f"baseline_volume_count_{minutes}m", vol_count)
            .withColumn(f"baseline_volume_mean_{minutes}m", vol_mean)
            .withColumn(f"baseline_volume_std_{minutes}m", vol_std)
            .withColumn(f"baseline_trades_count_{minutes}m", trades_count)
            .withColumn(f"baseline_trades_mean_{minutes}m", trades_mean)
            .withColumn(f"baseline_trades_std_{minutes}m", trades_std)

            # Recomputed features use the same validity conditions as the pipeline.
            .withColumn(
                f"recomputed_volatility_{minutes}m",
                F.when(ret_count == minutes, ret_std),
            )
            .withColumn(
                f"recomputed_return_zscore_{minutes}m",
                F.when(
                    (ret_count == minutes)
                    & (ret_std > 0)
                    & F.col("recomputed_log_return_1m").isNotNull(),
                    (F.col("recomputed_log_return_1m") - ret_mean) / ret_std,
                ),
            )
            .withColumn(
                f"recomputed_volume_zscore_{minutes}m",
                F.when(
                    (vol_count == minutes) & (vol_std > 0),
                    (F.col("base_volume") - vol_mean) / vol_std,
                ),
            )
            .withColumn(
                f"recomputed_trades_zscore_{minutes}m",
                F.when(
                    (trades_count == minutes) & (trades_std > 0),
                    (F.col("trade_count") - trades_mean) / trades_std,
                ),
            )
        )

    event_df = history.filter(F.col("open_time_us") == event_us)
    event_rows = event_df.collect()

    if len(event_rows) != 1:
        print(f"ERROR: expected one event candle, found {len(event_rows)}.")
        return False

    event_row = event_rows[0].asDict()
    print("\nEVENT CANDLE")
    event_df.select(
        "open_time", "open", "high", "low", "close",
        "base_volume", "quote_volume", "trade_count",
        "taker_buy_ratio", "log_return_1m", "recomputed_log_return_1m",
    ).show(truncate=False, vertical=True)

    # Display rolling means and standard deviations for the event candle.
    baseline_columns = []
    for minutes in WINDOWS:
        baseline_columns.extend([
            f"baseline_return_count_{minutes}m",
            f"baseline_return_mean_{minutes}m",
            f"baseline_return_std_{minutes}m",
            f"baseline_volume_count_{minutes}m",
            f"baseline_volume_mean_{minutes}m",
            f"baseline_volume_std_{minutes}m",
            f"baseline_trades_count_{minutes}m",
            f"baseline_trades_mean_{minutes}m",
            f"baseline_trades_std_{minutes}m",
        ])

    print("\nPREVIOUS ROLLING BASELINES")
    event_df.select(*baseline_columns).show(truncate=False, vertical=True)

    # Compare the stored values against independent calculations.
    print("\nSTORED FEATURES VS RECOMPUTED FEATURES")
    checks = [
        compare_value(
            "log_return_1m",
            event_row.get("log_return_1m"),
            event_row.get("recomputed_log_return_1m"),
        )
    ]

    for minutes in WINDOWS:
        checks.extend([
            compare_value(
                f"volatility_{minutes}m",
                event_row.get(f"volatility_{minutes}m"),
                event_row.get(f"recomputed_volatility_{minutes}m"),
            ),
            compare_value(
                f"return_zscore_{minutes}m",
                event_row.get(f"return_zscore_{minutes}m"),
                event_row.get(f"recomputed_return_zscore_{minutes}m"),
            ),
            compare_value(
                f"volume_zscore_{minutes}m",
                event_row.get(f"volume_zscore_{minutes}m"),
                event_row.get(f"recomputed_volume_zscore_{minutes}m"),
            ),
            compare_value(
                f"trades_zscore_{minutes}m",
                event_row.get(f"trades_zscore_{minutes}m"),
                event_row.get(f"recomputed_trades_zscore_{minutes}m"),
            ),
        ])

    # Show the event candle and three candles before/after it.
    nearby_start = event_us - NEARBY_MINUTES * MINUTE_US
    nearby_end = event_us + NEARBY_MINUTES * MINUTE_US

    print("\nNEARBY CANDLES (-3 TO +3 MINUTES)")
    history.filter(
        F.col("open_time_us").between(nearby_start, nearby_end)
    ).select(
        "open_time", "open", "high", "low", "close",
        "base_volume", "trade_count", "taker_buy_ratio",
        "log_return_1m", "recomputed_log_return_1m",
        "return_zscore_5m", "recomputed_return_zscore_5m",
        "volume_zscore_5m", "recomputed_volume_zscore_5m",
        "trades_zscore_5m", "recomputed_trades_zscore_5m",
    ).orderBy("open_time_us").show(truncate=False)

    comparison_passed = all(checks)

    print("\nEVENT VALIDATION")
    print(f"CONTINUOUS_HISTORY: {'PASS' if continuous else 'CHECK'}")
    print(
        "FEATURE_COMPARISON: "
        f"{'PASS' if comparison_passed else 'MISMATCH'}"
    )

    return continuous and comparison_passed


# ============================================================
# MAIN
# ============================================================

def main():
    spark = None

    try:
        print("=" * 78)
        print("BINANCE EXTREME FEATURE EVENT INSPECTION")
        print("=" * 78)

        spark = (
            SparkSession.builder
            .appName("BinanceExtremeFeatureInspection")
            .config(
                "spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension",
            )
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )

        spark.sparkContext.setLogLevel("WARN")

        print(f"Spark version: {spark.version}")
        print(f"Delta dataset: {DELTA_PATH}")
        print(f"Symbol: {SYMBOL}")
        print(f"Rolling windows: {WINDOWS}")

        delta_df = spark.read.format("delta").load(DELTA_PATH)

        print("\nDELTA DATASET SCHEMA")
        delta_df.printSchema()
        validate_columns(delta_df)
        print("Required columns: PASS")

        results = []
        for event in EVENTS:
            results.append((event["label"], inspect_event(delta_df, event)))

        print("\n" + "=" * 78)
        print("FINAL INSPECTION SUMMARY")
        print("=" * 78)

        for label, passed in results:
            print(f"{label}: {'PASS' if passed else 'CHECK'}")

        if all(passed for _, passed in results):
            print("\nFEATURE_EVENT_INSPECTION_STATUS: PASS")
        else:
            print("\nFEATURE_EVENT_INSPECTION_STATUS: CHECK")
            print("Review mismatches or incomplete history above.")
            print("The Delta dataset has not been modified.")

    finally:
        if spark is not None:
            spark.stop()
            print("\nSpark session stopped.")


if __name__ == "__main__":
    main()
