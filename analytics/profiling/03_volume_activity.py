
from pathlib import Path
from datetime import datetime
import json
import shutil

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    DoubleType,
)


# ============================================================
# 1. PROJECT CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]

RAW_DIR = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "binance"
    / "spot"
    / "klines"
    / "1m"
    / "monthly"
)

OUTPUT_DIR = (
    PROJECT_ROOT
    / "docs"
    / "profiling"
    / "volume_activity"
)

# Persistent Docker volume
DELTA_OUTPUT = Path(
    "/home/jovyan/lakehouse/silver/volume_activity"
)

EXPECTED_ROWS = {
    "BTCUSDT": 525_600,
    "ETHUSDT": 525_600,
}

EXPECTED_FILES = 24


# ============================================================
# 2. BINANCE KLINES SCHEMA
# ============================================================

schema = StructType([
    StructField("open_time", LongType(), True),
    StructField("open", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("close", DoubleType(), True),
    StructField("volume", DoubleType(), True),
    StructField("close_time", LongType(), True),
    StructField("quote_asset_volume", DoubleType(), True),
    StructField("number_of_trades", LongType(), True),
    StructField("taker_buy_base_volume", DoubleType(), True),
    StructField("taker_buy_quote_volume", DoubleType(), True),
    StructField("ignore", DoubleType(), True),
])


# ============================================================
# 3. HELPER FUNCTIONS
# ============================================================

def save_single_csv(dataframe, target_file):

    target_file.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temp_dir = (
        target_file.parent
        / f"_{target_file.stem}_spark_tmp"
    )

    if temp_dir.exists():
        shutil.rmtree(temp_dir)

    (
        dataframe.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(str(temp_dir))
    )

    part_files = list(temp_dir.glob("part-*.csv"))

    if len(part_files) != 1:
        raise RuntimeError(
            f"Expected one CSV file, found {len(part_files)}"
        )

    if target_file.exists():
        target_file.unlink()

    shutil.move(
        str(part_files[0]),
        str(target_file)
    )

    shutil.rmtree(temp_dir, ignore_errors=True)


def save_json(data, target_file):

    target_file.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with open(target_file, "w", encoding="utf-8") as file:
        json.dump(
            data,
            file,
            indent=4,
            default=str
        )


# ============================================================
# 4. MAIN
# ============================================================

def main():

    print("=" * 65)
    print("BINANCE VOLUME & TRADING ACTIVITY ANALYSIS")
    print("=" * 65)

    # --------------------------------------------------------
    # 4.1 Locate historical CSV files
    # --------------------------------------------------------

    if not RAW_DIR.exists():
        raise FileNotFoundError(
            f"Historical data directory not found: {RAW_DIR}"
        )

    csv_files = sorted(
        RAW_DIR.glob("*/*/*.csv")
    )

    print(f"\nHistorical CSV files found: {len(csv_files)}")

    if len(csv_files) != EXPECTED_FILES:
        raise RuntimeError(
            f"Expected {EXPECTED_FILES} CSV files, "
            f"found {len(csv_files)}"
        )

    # --------------------------------------------------------
    # 4.2 Initialize Spark
    # --------------------------------------------------------

    spark = (
        SparkSession.builder
        .appName("BinanceVolumeActivityAnalysis")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    spark.conf.set(
        "spark.sql.shuffle.partitions",
        "8"
    )

    try:

        # ----------------------------------------------------
        # 4.3 Read historical data
        # ----------------------------------------------------

        raw = (
            spark.read
            .schema(schema)
            .option("header", "false")
            .option("mode", "FAILFAST")
            .csv([str(file) for file in csv_files])
        )

        df = (
            raw
            .withColumn(
                "source_file",
                F.input_file_name()
            )
            .withColumn(
                "symbol",
                F.regexp_extract(
                    F.col("source_file"),
                    r"/(BTCUSDT|ETHUSDT)/[^/]+\.csv$",
                    1
                )
            )
            # Binance timestamps are in microseconds
            .withColumn(
                "event_time",
                F.expr("timestamp_micros(open_time)")
            )
            .withColumn(
                "month",
                F.date_format("event_time", "yyyy-MM")
            )
        )

        total_rows = df.count()

        print(f"\nTotal historical rows: {total_rows:,}")

        # ----------------------------------------------------
        # 4.4 Data quality validation
        # ----------------------------------------------------

        print("\nDATA QUALITY VALIDATION")

        symbol_stats = (
            df.groupBy("symbol")
            .agg(
                F.count("*").alias("row_count"),
                F.countDistinct("open_time").alias(
                    "unique_open_times"
                )
            )
            .collect()
        )

        row_counts = {
            row["symbol"]: int(row["row_count"])
            for row in symbol_stats
        }

        unique_counts = {
            row["symbol"]: int(row["unique_open_times"])
            for row in symbol_stats
        }

        invalid_symbol_rows = df.filter(
            F.col("symbol").isNull()
            | (~F.col("symbol").isin("BTCUSDT", "ETHUSDT"))
        ).count()

        invalid_core_rows = df.filter(
            F.col("open_time").isNull()
            | F.col("open").isNull()
            | F.col("high").isNull()
            | F.col("low").isNull()
            | F.col("close").isNull()
            | F.col("volume").isNull()
            | F.col("quote_asset_volume").isNull()
            | F.col("number_of_trades").isNull()
            | F.col("taker_buy_base_volume").isNull()
            | F.col("taker_buy_quote_volume").isNull()
        ).count()

        invalid_ohlc_rows = df.filter(
            (F.col("open") <= 0)
            | (F.col("high") <= 0)
            | (F.col("low") <= 0)
            | (F.col("close") <= 0)
            | (F.col("high") < F.col("low"))
            | (F.col("open") < F.col("low"))
            | (F.col("open") > F.col("high"))
            | (F.col("close") < F.col("low"))
            | (F.col("close") > F.col("high"))
        ).count()

        invalid_volume_rows = df.filter(
            (F.col("volume") < 0)
            | (F.col("quote_asset_volume") < 0)
            | (F.col("number_of_trades") < 0)
            | (F.col("taker_buy_base_volume") < 0)
            | (F.col("taker_buy_quote_volume") < 0)
        ).count()

        invalid_taker_buy_rows = df.filter(
            (
                F.col("taker_buy_base_volume")
                > F.col("volume") + F.lit(1e-8)
            )
            | (
                F.col("taker_buy_quote_volume")
                > F.col("quote_asset_volume") + F.lit(1e-8)
            )
        ).count()

        duplicate_key_groups = (
            df.groupBy("symbol", "open_time")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        row_count_check = (
            row_counts == EXPECTED_ROWS
        )

        unique_timestamp_check = (
            unique_counts == EXPECTED_ROWS
        )

        checks = {
            "expected_input_files": len(csv_files) == EXPECTED_FILES,
            "expected_row_counts": row_count_check,
            "unique_timestamps": unique_timestamp_check,
            "valid_symbols": invalid_symbol_rows == 0,
            "non_null_core_values": invalid_core_rows == 0,
            "valid_ohlc": invalid_ohlc_rows == 0,
            "non_negative_volumes": invalid_volume_rows == 0,
            "valid_taker_buy_volumes": invalid_taker_buy_rows == 0,
            "no_duplicate_timestamps": duplicate_key_groups == 0,
        }

        for name, passed in checks.items():
            print(
                f"{name}: {'PASS' if passed else 'FAIL'}"
            )

        quality_status = (
            "PASS"
            if all(checks.values())
            else "FAIL"
        )

        print(f"\nDATA QUALITY STATUS: {quality_status}")

        time_range = df.agg(
            F.min("event_time").alias("first"),
            F.max("event_time").alias("last")
        ).first()

        audit = {
            "analysis": "Volume and Trading Activity",
            "period": "2025-12 to 2026-11",
            "interval": "1m",
            "input_files": len(csv_files),
            "total_rows": total_rows,
            "row_counts": row_counts,
            "unique_timestamp_counts": unique_counts,
            "duplicate_key_groups": duplicate_key_groups,
            "invalid_symbol_rows": invalid_symbol_rows,
            "invalid_core_rows": invalid_core_rows,
            "invalid_ohlc_rows": invalid_ohlc_rows,
            "invalid_volume_rows": invalid_volume_rows,
            "invalid_taker_buy_rows": invalid_taker_buy_rows,
            "first_timestamp": str(time_range["first"]),
            "last_timestamp": str(time_range["last"]),
            "checks": checks,
            "quality_status": quality_status,
        }

        OUTPUT_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        audit_path = (
            OUTPUT_DIR / "volume_activity_audit.json"
        )

        save_json(audit, audit_path)

        if quality_status != "PASS":
            raise RuntimeError(
                "Data quality validation failed. "
                "Inspect the audit JSON before continuing."
            )

        # ----------------------------------------------------
        # 4.5 Define rolling windows
        # ----------------------------------------------------

        # One row represents one minute.
        # Historical audit confirmed continuous minute data.

        ordered_window = (
            Window
            .partitionBy("symbol")
            .orderBy("open_time")
        )

        window_15m = ordered_window.rowsBetween(
            -14, 0
        )

        window_60m = ordered_window.rowsBetween(
            -59, 0
        )

        # Previous 60 observations, excluding current candle
        previous_60m = ordered_window.rowsBetween(
            -60, -1
        )

        # ----------------------------------------------------
        # 4.6 Calculate volume and trading features
        # ----------------------------------------------------

        print("\nCALCULATING VOLUME FEATURES...")

        features = (
            df.select(
                "symbol",
                "month",
                "event_time",
                "open_time",
                "volume",
                "quote_asset_volume",
                "number_of_trades",
                "taker_buy_base_volume",
                "taker_buy_quote_volume",
            )

            # Estimated taker sell volumes
            .withColumn(
                "taker_sell_base_volume",
                F.greatest(
                    F.col("volume")
                    - F.col("taker_buy_base_volume"),
                    F.lit(0.0)
                )
            )

            .withColumn(
                "taker_sell_quote_volume",
                F.greatest(
                    F.col("quote_asset_volume")
                    - F.col("taker_buy_quote_volume"),
                    F.lit(0.0)
                )
            )

            # Average transaction size
            .withColumn(
                "avg_trade_size_base",
                F.when(
                    F.col("number_of_trades") > 0,
                    F.col("volume") / F.col("number_of_trades")
                )
            )

            .withColumn(
                "avg_trade_size_usdt",
                F.when(
                    F.col("number_of_trades") > 0,
                    F.col("quote_asset_volume")
                    / F.col("number_of_trades")
                )
            )

            # Taker buy ratio
            .withColumn(
                "taker_buy_ratio",
                F.when(
                    F.col("quote_asset_volume") > 0,
                    F.col("taker_buy_quote_volume")
                    / F.col("quote_asset_volume")
                )
            )

            # Buy/Sell imbalance: theoretical range [-1, 1]
            .withColumn(
                "buy_sell_imbalance",
                2 * F.col("taker_buy_ratio") - 1
            )

            # Rolling volume: 15 minutes
            .withColumn(
                "rolling_15m_base_volume",
                F.sum("volume").over(window_15m)
            )

            .withColumn(
                "rolling_15m_quote_volume_usdt",
                F.sum("quote_asset_volume").over(window_15m)
            )

            .withColumn(
                "rolling_15m_trades",
                F.sum("number_of_trades").over(window_15m)
            )

            # Rolling volume: 60 minutes
            .withColumn(
                "rolling_60m_base_volume",
                F.sum("volume").over(window_60m)
            )

            .withColumn(
                "rolling_60m_quote_volume_usdt",
                F.sum("quote_asset_volume").over(window_60m)
            )

            .withColumn(
                "rolling_60m_trades",
                F.sum("number_of_trades").over(window_60m)
            )

            # Rolling observation counts
            .withColumn(
                "rolling_15m_observations",
                F.count(F.lit(1)).over(window_15m)
            )

            .withColumn(
                "rolling_60m_observations",
                F.count(F.lit(1)).over(window_60m)
            )

            # Average trading activity per minute
            .withColumn(
                "rolling_15m_avg_trades_per_minute",
                F.col("rolling_15m_trades")
                / F.col("rolling_15m_observations")
            )

            .withColumn(
                "rolling_60m_avg_trades_per_minute",
                F.col("rolling_60m_trades")
                / F.col("rolling_60m_observations")
            )

            .withColumn(
                "rolling_15m_avg_quote_volume_per_minute",
                F.col("rolling_15m_quote_volume_usdt")
                / F.col("rolling_15m_observations")
            )

            .withColumn(
                "rolling_60m_avg_quote_volume_per_minute",
                F.col("rolling_60m_quote_volume_usdt")
                / F.col("rolling_60m_observations")
            )

            # Previous 60-minute baseline
            .withColumn(
                "previous_60m_avg_quote_volume",
                F.avg("quote_asset_volume").over(previous_60m)
            )

            .withColumn(
                "previous_60m_std_quote_volume",
                F.stddev_pop("quote_asset_volume").over(previous_60m)
            )

            .withColumn(
                "previous_60m_avg_trades",
                F.avg("number_of_trades").over(previous_60m)
            )

            .withColumn(
                "previous_60m_std_trades",
                F.stddev_pop("number_of_trades").over(previous_60m)
            )

            # Volume anomaly indicators (exploratory)
            .withColumn(
                "quote_volume_zscore_60m",
                F.when(
                    F.col("previous_60m_std_quote_volume") > 0,
                    (
                        F.col("quote_asset_volume")
                        - F.col("previous_60m_avg_quote_volume")
                    )
                    / F.col("previous_60m_std_quote_volume")
                )
            )

            .withColumn(
                "trade_count_zscore_60m",
                F.when(
                    F.col("previous_60m_std_trades") > 0,
                    (
                        F.col("number_of_trades")
                        - F.col("previous_60m_avg_trades")
                    )
                    / F.col("previous_60m_std_trades")
                )
            )

            .withColumn(
                "quote_volume_ratio_to_previous_60m_avg",
                F.when(
                    F.col("previous_60m_avg_quote_volume") > 0,
                    F.col("quote_asset_volume")
                    / F.col("previous_60m_avg_quote_volume")
                )
            )

            .withColumn(
                "trade_count_ratio_to_previous_60m_avg",
                F.when(
                    F.col("previous_60m_avg_trades") > 0,
                    F.col("number_of_trades")
                    / F.col("previous_60m_avg_trades")
                )
            )
        )

        # ----------------------------------------------------
        # 4.7 Generate global summary
        # ----------------------------------------------------

        print("\nGENERATING GLOBAL SUMMARY...")

        summary = (
            features.groupBy("symbol")
            .agg(
                F.count("*").alias("candle_count"),

                F.sum("volume").alias(
                    "total_base_volume"
                ),

                F.sum("quote_asset_volume").alias(
                    "total_quote_volume_usdt"
                ),

                F.sum("number_of_trades").alias(
                    "total_trades"
                ),

                F.avg("volume").alias(
                    "avg_base_volume_per_minute"
                ),

                F.expr(
                    "percentile_approx(volume, 0.50, 10000)"
                ).alias("median_base_volume_per_minute"),

                F.expr(
                    "percentile_approx(volume, 0.95, 10000)"
                ).alias("p95_base_volume_per_minute"),

                F.expr(
                    "percentile_approx(volume, 0.99, 10000)"
                ).alias("p99_base_volume_per_minute"),

                F.avg("quote_asset_volume").alias(
                    "avg_quote_volume_per_minute_usdt"
                ),

                F.expr(
                    "percentile_approx(quote_asset_volume, 0.50, 10000)"
                ).alias("median_quote_volume_per_minute_usdt"),

                F.expr(
                    "percentile_approx(quote_asset_volume, 0.95, 10000)"
                ).alias("p95_quote_volume_per_minute_usdt"),

                F.expr(
                    "percentile_approx(quote_asset_volume, 0.99, 10000)"
                ).alias("p99_quote_volume_per_minute_usdt"),

                F.avg("number_of_trades").alias(
                    "avg_trades_per_minute"
                ),

                F.expr(
                    "percentile_approx(number_of_trades, 0.50, 10000)"
                ).alias("median_trades_per_minute"),

                F.expr(
                    "percentile_approx(number_of_trades, 0.95, 10000)"
                ).alias("p95_trades_per_minute"),

                F.expr(
                    "percentile_approx(number_of_trades, 0.99, 10000)"
                ).alias("p99_trades_per_minute"),

                (
                    F.sum("quote_asset_volume")
                    / F.sum("number_of_trades")
                ).alias("overall_avg_trade_size_usdt"),

                (
                    F.sum("taker_buy_quote_volume")
                    / F.sum("quote_asset_volume")
                ).alias("weighted_taker_buy_ratio"),

                F.max("rolling_15m_quote_volume_usdt").alias(
                    "max_rolling_15m_quote_volume_usdt"
                ),

                F.max("rolling_60m_quote_volume_usdt").alias(
                    "max_rolling_60m_quote_volume_usdt"
                ),

                F.max("quote_volume_zscore_60m").alias(
                    "max_quote_volume_zscore_60m"
                ),

                F.max("trade_count_zscore_60m").alias(
                    "max_trade_count_zscore_60m"
                ),
            )
            .withColumn(
                "weighted_buy_sell_imbalance",
                2 * F.col("weighted_taker_buy_ratio") - 1
            )
            .orderBy("symbol")
        )

        # ----------------------------------------------------
        # 4.8 Generate monthly summary
        # ----------------------------------------------------

        print("\nGENERATING MONTHLY SUMMARY...")

        monthly_summary = (
            features.groupBy("symbol", "month")
            .agg(
                F.count("*").alias("candle_count"),

                F.sum("volume").alias(
                    "total_base_volume"
                ),

                F.sum("quote_asset_volume").alias(
                    "total_quote_volume_usdt"
                ),

                F.sum("number_of_trades").alias(
                    "total_trades"
                ),

                F.avg("quote_asset_volume").alias(
                    "avg_quote_volume_per_minute_usdt"
                ),

                F.expr(
                    "percentile_approx(quote_asset_volume, 0.95, 10000)"
                ).alias("p95_quote_volume_per_minute_usdt"),

                F.avg("number_of_trades").alias(
                    "avg_trades_per_minute"
                ),

                F.expr(
                    "percentile_approx(number_of_trades, 0.95, 10000)"
                ).alias("p95_trades_per_minute"),

                (
                    F.sum("taker_buy_quote_volume")
                    / F.sum("quote_asset_volume")
                ).alias("weighted_taker_buy_ratio"),

                (
                    F.sum("quote_asset_volume")
                    / F.sum("number_of_trades")
                ).alias("overall_avg_trade_size_usdt"),

                F.max("rolling_60m_quote_volume_usdt").alias(
                    "max_rolling_60m_quote_volume_usdt"
                ),

                F.max("quote_volume_zscore_60m").alias(
                    "max_quote_volume_zscore_60m"
                ),

                F.max("trade_count_zscore_60m").alias(
                    "max_trade_count_zscore_60m"
                ),
            )
            .orderBy("symbol", "month")
        )

        # ----------------------------------------------------
        # 4.9 Persist enriched data in Delta Lake
        # ----------------------------------------------------

        print("\nWRITING SILVER DELTA DATA...")

        DELTA_OUTPUT.parent.mkdir(
            parents=True,
            exist_ok=True
        )

        (
            features
            .repartition(8, "symbol", "month")
            .write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("symbol", "month")
            .save(str(DELTA_OUTPUT))
        )

        # Verify persistence
        delta_rows = (
            spark.read
            .format("delta")
            .load(str(DELTA_OUTPUT))
            .count()
        )

        if delta_rows != total_rows:
            raise RuntimeError(
                f"Delta row mismatch: "
                f"{delta_rows} != {total_rows}"
            )

        print(f"Delta rows verified: {delta_rows:,}")

        # ----------------------------------------------------
        # 4.10 Save documentation reports
        # ----------------------------------------------------

        print("\nSAVING REPORTS...")

        summary_path = (
            OUTPUT_DIR / "volume_activity_summary.csv"
        )

        monthly_path = (
            OUTPUT_DIR / "monthly_volume_activity.csv"
        )

        save_single_csv(summary, summary_path)

        save_single_csv(
            monthly_summary,
            monthly_path
        )

        # ----------------------------------------------------
        # 4.11 Final validation and audit
        # ----------------------------------------------------

        summary.show(truncate=False)

        print("\nMONTHLY SUMMARY:")
        monthly_summary.show(30, truncate=False)

        monthly_count = monthly_summary.count()

        if monthly_count != 24:
            raise RuntimeError(
                f"Expected 24 monthly groups, "
                f"found {monthly_count}"
            )

        audit.update({
            "feature_rows": total_rows,
            "delta_rows_verified": delta_rows,
            "monthly_groups": monthly_count,
            "delta_output": str(DELTA_OUTPUT),
            "summary_csv": str(summary_path),
            "monthly_csv": str(monthly_path),
            "analysis_status": "PASS",
        })

        save_json(audit, audit_path)

        print("\n" + "=" * 65)
        print("VOLUME & TRADING ACTIVITY ANALYSIS COMPLETED")
        print("=" * 65)

        print(f"Historical rows: {total_rows:,}")
        print(f"Delta rows: {delta_rows:,}")
        print(f"Monthly groups: {monthly_count}")
        print(f"Delta location: {DELTA_OUTPUT}")
        print(f"Reports location: {OUTPUT_DIR}")

        print("\nVOLUME_ACTIVITY_ANALYSIS_PASSED")

    finally:
        # Stop Spark only after ALL calculations and writes
        spark.stop()


if __name__ == "__main__":
    main()
