
#!/usr/bin/env python3

"""
BINANCE MARKET FEATURE ENGINEERING

Source:
    Binance Spot 1m Klines
    BTCUSDT + ETHUSDT
    December 2025 - November 2026

Processing:
    PySpark 4.0
    Rolling windows: 5m, 15m, 60m

Output:
    Delta Lake: lakehouse/silver/market_features
    CSV: docs/feature_engineering/feature_summary.csv
    JSON: docs/feature_engineering/feature_audit.json

Optional:
    --layers-only verifies the archives and builds just historical Bronze and Silver.
    --materialize-layers also rebuilds the features from that validated Silver table.
"""

import argparse
import json
import math
import os
import sys
import zipfile
from functools import reduce
from operator import or_
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.storagelevel import StorageLevel


# ============================================================
# 1. CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(os.environ.get("BINANCE_PROJECT_ROOT", "/home/jovyan/work"))

RAW_ROOT = (
    PROJECT_ROOT
    / "data/raw/binance/spot/klines/1m/monthly"
)

DELTA_OUTPUT = Path(
    os.environ.get("BINANCE_HISTORICAL_FEATURE_PATH", "/home/jovyan/lakehouse/silver/market_features")
)

REPORT_ROOT = Path(os.environ.get("BINANCE_FEATURE_REPORT_DIR", str(PROJECT_ROOT / "docs/feature_engineering")))

SUMMARY_PATH = REPORT_ROOT / "feature_summary.csv"
AUDIT_PATH = REPORT_ROOT / "feature_audit.json"

SYMBOLS = ["BTCUSDT", "ETHUSDT"]

WINDOWS = [5, 15, 60]

# Spread the final write over several smaller tasks. This is especially
# useful when Spark runs locally with a small driver heap.
OUTPUT_PARTITIONS = 8
MAX_RECORDS_PER_FILE = 150_000

EXPECTED_FILES = 24
EXPECTED_ROWS_PER_SYMBOL = 525_600
EXPECTED_TOTAL_ROWS = 1_051_200

EXPECTED_FIRST_TIMESTAMP = "2025-12-01 00:00:00"
EXPECTED_LAST_TIMESTAMP = "2026-11-30 23:59:00"


# ============================================================
# 2. BINANCE CSV SCHEMA
# ============================================================

BINANCE_SCHEMA = T.StructType([
    T.StructField("open_time", T.LongType(), True),
    T.StructField("open", T.DoubleType(), True),
    T.StructField("high", T.DoubleType(), True),
    T.StructField("low", T.DoubleType(), True),
    T.StructField("close", T.DoubleType(), True),
    T.StructField("volume", T.DoubleType(), True),
    T.StructField("close_time", T.LongType(), True),
    T.StructField("quote_asset_volume", T.DoubleType(), True),
    T.StructField("number_of_trades", T.LongType(), True),
    T.StructField(
        "taker_buy_base_asset_volume",
        T.DoubleType(),
        True
    ),
    T.StructField(
        "taker_buy_quote_asset_volume",
        T.DoubleType(),
        True
    ),
    T.StructField("ignore", T.DoubleType(), True),
])


# ============================================================
# 3. HELPER FUNCTIONS
# ============================================================

def count_as_int(value):
    return int(value or 0)


def save_json(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)

    with open(path, "w", encoding="utf-8") as file:
        json.dump(
            content,
            file,
            indent=4,
            default=str
        )


def verify_sources(input_files):
    """Require all 24 named archives, SHA-256 checks and exact CSV contents."""
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from ingestion.batch.download_historical import generate_months, matches_archive, verify_checksum

    expected = {
        RAW_ROOT / period / symbol / f"{symbol}-1m-{period}.csv"
        for period in generate_months() for symbol in SYMBOLS
    }
    if set(input_files) != expected:
        raise ValueError("Historical CSV paths do not match the configured symbols and months")
    for csv_path in input_files:
        archive_path = csv_path.with_suffix(".zip")
        verify_checksum(archive_path, archive_path.with_suffix(".zip.CHECKSUM"))
        with zipfile.ZipFile(archive_path) as archive:
            if not matches_archive(archive, csv_path):
                raise ValueError(f"Historical CSV differs from its archive: {csv_path}")
    print(f"Verified SHA-256 and CSV contents for {len(input_files)} archives")


def materialize(spark, frame, path):
    """Write a dedicated, versioned historical Delta snapshot and read it back."""
    (frame.write.format("delta").mode("overwrite")
     .option("maxRecordsPerFile", MAX_RECORDS_PER_FILE)
     .partitionBy("symbol").save(str(path)))
    saved = spark.read.format("delta").load(str(path))
    counts = {r.symbol: r["count"] for r in saved.groupBy("symbol").count().collect()}
    if counts != {symbol: EXPECTED_ROWS_PER_SYMBOL for symbol in SYMBOLS}:
        raise RuntimeError(f"Historical Delta row mismatch at {path}: {counts}")
    print(f"Delta verified {path} {counts}")
    return saved


# ============================================================
# 4. MAIN PIPELINE
# ============================================================

def main():

    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--layers-only", action="store_true")
    mode.add_argument("--materialize-layers", action="store_true")
    args = parser.parse_args()
    build_layers = args.layers_only or args.materialize_layers
    lakehouse = Path(os.environ.get("BINANCE_LAKEHOUSE_ROOT", "/home/jovyan/lakehouse"))
    bronze = lakehouse / "bronze/binance_historical_klines_1m"
    silver = lakehouse / "silver/binance_historical_candles_1m"
    spark = None
    features = None

    try:

        print("=" * 65)
        print("BINANCE MARKET FEATURE ENGINEERING")
        print("=" * 65)

        # ----------------------------------------------------
        # STEP 1: DISCOVER HISTORICAL FILES
        # ----------------------------------------------------

        input_files = sorted(
            RAW_ROOT.glob("*/*/*.csv")
        )

        print(f"\nHistorical files found: {len(input_files)}")

        if len(input_files) != EXPECTED_FILES:
            raise RuntimeError(
                f"Expected {EXPECTED_FILES} files, "
                f"found {len(input_files)}"
            )
        if build_layers:
            if DELTA_OUTPUT.resolve() in {bronze.resolve(), silver.resolve()}:
                raise ValueError("Historical layers must be separate from the feature table")
            verify_sources(input_files)

        # ----------------------------------------------------
        # STEP 2: CREATE SPARK SESSION
        # ----------------------------------------------------

        spark = (
            SparkSession.builder
            .appName("BinanceMarketFeatureEngineering")
            .config(
                "spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension"
            )
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog"
            )
            .config(
                "spark.sql.shuffle.partitions",
                str(OUTPUT_PARTITIONS)
            )
            .config(
                "spark.sql.adaptive.enabled",
                "true"
            )
            .config(
                "spark.sql.session.timeZone",
                "UTC"
            )
            .getOrCreate()
        )

        spark.sparkContext.setLogLevel("WARN")

        print("Spark:", spark.version)
        print(f"Configured output partitions: {OUTPUT_PARTITIONS}")

        # ----------------------------------------------------
        # STEP 3: LOAD HISTORICAL CSV FILES
        # ----------------------------------------------------

        raw = (
            spark.read
            .schema(BINANCE_SCHEMA)
            .option("header", "false")
            .option("mode", "FAILFAST")
            .csv([str(path) for path in input_files])
        )

        # Extract symbol from the original file path.

        raw = raw.withColumn(
            "symbol",
            F.regexp_extract(
                F.input_file_name(),
                r"/(BTCUSDT|ETHUSDT)/",
                1
            )
        )
        if build_layers:
            raw = raw.withColumn("source_file", F.regexp_extract(F.input_file_name(), r"([^/]+)$", 1))
            raw = materialize(spark, raw, bronze)

        # Binance timestamps were verified as microseconds
        # in the historical data audit.

        df = (
            raw
            .withColumnRenamed(
                "open_time",
                "open_time_us"
            )
            .withColumnRenamed(
                "close_time",
                "close_time_us"
            )
            .withColumn(
                "open_time",
                F.expr("timestamp_micros(open_time_us)")
            )
            .withColumn(
                "close_time",
                F.expr("timestamp_micros(close_time_us)")
            )
        )

        print("\nHistorical data loaded.")

        # ----------------------------------------------------
        # STEP 4: DATA QUALITY VALIDATION
        # ----------------------------------------------------

        print("\nDATA QUALITY VALIDATION")

        core_columns = [
            "open_time",
            "close_time",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "quote_asset_volume",
            "number_of_trades",
            "taker_buy_base_asset_volume",
            "taker_buy_quote_asset_volume"
        ]

        invalid_core = reduce(
            or_,
            [F.col(c).isNull() for c in core_columns]
        )
        for field in BINANCE_SCHEMA.fields:
            if isinstance(field.dataType, T.DoubleType):
                numeric = F.col(field.name)
                invalid_core = invalid_core | F.isnan(numeric) | numeric.isin(float("inf"), float("-inf"))

        invalid_ohlc = (
            (F.col("high") < F.greatest(
                "open", "close", "low"
            ))
            |
            (F.col("low") > F.least(
                "open", "close", "high"
            ))
            |
            (F.col("high") < F.col("low"))
            |
            (F.col("open") <= 0)
            |
            (F.col("close") <= 0)
            |
            (F.col("high") <= 0)
            |
            (F.col("low") <= 0)
        )

        invalid_volume = (
            (F.col("volume") < 0)
            |
            (F.col("quote_asset_volume") < 0)
            |
            (F.col("number_of_trades") < 0)
        )

        invalid_taker = (
            (F.col("taker_buy_base_asset_volume") < 0)
            |
            (
                F.col("taker_buy_base_asset_volume")
                > F.col("volume")
            )
            |
            (F.col("taker_buy_quote_asset_volume") < 0)
            |
            (
                F.col("taker_buy_quote_asset_volume")
                > F.col("quote_asset_volume")
            )
        )

        invalid_symbol = ~F.col("symbol").isin(SYMBOLS)

        off_grid = (
            F.date_format(
                "open_time",
                "ss.SSSSSS"
            ) != "00.000000"
        ) | (F.col("close_time_us") != F.col("open_time_us") + 59_999_999)
        if build_layers:
            expected_file = F.concat(F.col("symbol"), F.lit("-1m-"),
                                     F.date_format("open_time", "yyyy-MM"), F.lit(".csv"))
            invalid_symbol = invalid_symbol | (F.col("source_file") != expected_file)

        quality = df.agg(
            F.count("*").alias("total_rows"),

            F.sum(
                F.when(invalid_core, 1).otherwise(0)
            ).alias("invalid_core"),

            F.sum(
                F.when(invalid_ohlc, 1).otherwise(0)
            ).alias("invalid_ohlc"),

            F.sum(
                F.when(invalid_volume, 1).otherwise(0)
            ).alias("invalid_volume"),

            F.sum(
                F.when(invalid_taker, 1).otherwise(0)
            ).alias("invalid_taker"),

            F.sum(
                F.when(invalid_symbol, 1).otherwise(0)
            ).alias("invalid_symbol"),

            F.sum(
                F.when(off_grid, 1).otherwise(0)
            ).alias("off_grid")
        ).first().asDict()

        total_rows = count_as_int(
            quality["total_rows"]
        )

        row_counts = {
            row["symbol"]: int(row["count"])
            for row in (
                df.groupBy("symbol")
                .count()
                .collect()
            )
        }

        unique_counts = {
            row["symbol"]: int(row["unique_timestamps"])
            for row in (
                df.groupBy("symbol")
                .agg(
                    F.countDistinct(
                        "open_time"
                    ).alias("unique_timestamps")
                )
                .collect()
            )
        }

        duplicate_groups = (
            df.groupBy("symbol", "open_time")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        timestamp_range = df.agg(
            F.date_format(F.min("open_time"), "yyyy-MM-dd HH:mm:ss").alias("first"),
            F.date_format(F.max("open_time"), "yyyy-MM-dd HH:mm:ss").alias("last")
        ).first()

        first_timestamp = str(timestamp_range["first"])
        last_timestamp = str(timestamp_range["last"])
        print(f"Historical range (UTC): {first_timestamp} through {last_timestamp}")

        quality_checks = {
            "expected_input_files": (
                len(input_files) == EXPECTED_FILES
            ),

            "expected_total_rows": (
                total_rows == EXPECTED_TOTAL_ROWS
            ),

            "expected_symbol_rows": (
                row_counts == {
                    "BTCUSDT": EXPECTED_ROWS_PER_SYMBOL,
                    "ETHUSDT": EXPECTED_ROWS_PER_SYMBOL
                }
            ),

            "unique_timestamps": (
                unique_counts == row_counts
            ),

            "no_duplicate_timestamps": (
                duplicate_groups == 0
            ),

            "valid_symbols": (
                count_as_int(quality["invalid_symbol"]) == 0
            ),

            "non_null_core_values": (
                count_as_int(quality["invalid_core"]) == 0
            ),

            "valid_ohlc": (
                count_as_int(quality["invalid_ohlc"]) == 0
            ),

            "non_negative_volumes": (
                count_as_int(quality["invalid_volume"]) == 0
            ),

            "valid_taker_buy_volumes": (
                count_as_int(quality["invalid_taker"]) == 0
            ),

            "minute_alignment": (
                count_as_int(quality["off_grid"]) == 0
            ),

            "expected_date_range": (
                first_timestamp == EXPECTED_FIRST_TIMESTAMP
                and last_timestamp == EXPECTED_LAST_TIMESTAMP
            )
        }

        for name, passed in quality_checks.items():
            print(
                f"{name}: "
                f"{'PASS' if passed else 'FAIL'}"
            )

        if not all(quality_checks.values()):
            raise RuntimeError(
                "Historical data quality validation failed."
            )

        print("\nDATA QUALITY STATUS: PASS")

        # ----------------------------------------------------
        # STEP 5: PREPARE TIME SERIES
        # ----------------------------------------------------

        print("\nPREPARING TIME SERIES FEATURES...")

        candles = (
            df
            .withColumnRenamed(
                "volume",
                "base_volume"
            )
            .withColumnRenamed(
                "quote_asset_volume",
                "quote_volume"
            )
            .withColumnRenamed(
                "number_of_trades",
                "trade_count"
            )
            .drop("ignore")
        )

        if build_layers:
            observations = (candles.withColumn("data_origin", F.lit("historical_exchange"))
                            .withColumn("taker_buy_ratio", F.when(
                                F.col("base_volume") > 0,
                                F.col("taker_buy_base_asset_volume") / F.col("base_volume"))))
            saved = materialize(spark, observations, silver)
            if args.layers_only:
                print("HISTORICAL_BRONZE_SILVER_VERIFIED")
                return
            # Keep downstream feature schemas identical to a direct CSV build.
            candles = saved.select(*candles.columns).drop("source_file")
        features = candles

        ordered_window = (
            Window
            .partitionBy("symbol")
            .orderBy("open_time")
        )

        features = (
            features
            .withColumn(
                "previous_close",
                F.lag("close", 1).over(ordered_window)
            )
            .withColumn(
                "previous_volume",
                F.lag("base_volume", 1).over(ordered_window)
            )
            .withColumn(
                "previous_trade_count",
                F.lag("trade_count", 1).over(ordered_window)
            )
        )

        # ----------------------------------------------------
        # STEP 6: PRICE FEATURES
        # ----------------------------------------------------

        print("Calculating price features...")

        features = (
            features

            .withColumn(
                "simple_return_1m",
                F.when(
                    F.col("previous_close") > 0,
                    (
                        F.col("close")
                        / F.col("previous_close")
                    ) - 1.0
                )
            )

            .withColumn(
                "log_return_1m",
                F.when(
                    F.col("previous_close") > 0,
                    F.log(
                        F.col("close")
                        / F.col("previous_close")
                    )
                )
            )

            .withColumn(
                "abs_log_return",
                F.abs(F.col("log_return_1m"))
            )
        )

        # ----------------------------------------------------
        # STEP 7: VOLUME FEATURES
        # ----------------------------------------------------

        print("Calculating volume features...")

        features = features.withColumn(
            "volume_change_1m",
            F.when(
                F.col("previous_volume") > 0,
                (
                    F.col("base_volume")
                    / F.col("previous_volume")
                ) - 1.0
            )
        )

        # ----------------------------------------------------
        # STEP 8: TRADING FREQUENCY FEATURES
        # ----------------------------------------------------

        print("Calculating trading frequency features...")

        features = features.withColumn(
            "trades_change_1m",
            F.when(
                F.col("previous_trade_count") > 0,
                (
                    F.col("trade_count")
                    / F.col("previous_trade_count")
                ) - 1.0
            )
        )

        # ----------------------------------------------------
        # STEP 9: MARKET PRESSURE FEATURES
        # ----------------------------------------------------

        print("Calculating market pressure features...")

        features = features.withColumn(
            "taker_buy_ratio",
            F.when(
                F.col("base_volume") > 0,
                (
                    F.col("taker_buy_base_asset_volume")
                    / F.col("base_volume")
                )
            )
        )

        # ----------------------------------------------------
        # STEP 10: TIME FEATURES
        # ----------------------------------------------------

        print("Calculating time features...")

        features = (
            features
            .withColumn(
                "hour_utc",
                F.hour("open_time")
            )
            .withColumn(
                "hour_sin",
                F.sin(
                    F.lit(2 * math.pi)
                    * F.col("hour_utc")
                    / F.lit(24.0)
                )
            )
            .withColumn(
                "hour_cos",
                F.cos(
                    F.lit(2 * math.pi)
                    * F.col("hour_utc")
                    / F.lit(24.0)
                )
            )
        )

        # ----------------------------------------------------
        # STEP 11: ROLLING WINDOW FEATURES
        # ----------------------------------------------------

        print("\nCALCULATING ROLLING FEATURES...")

        for minutes in WINDOWS:

            print(f"Processing {minutes}-minute window...")

            # IMPORTANT:
            # The window ends at -1.
            # The current observation is excluded
            # from historical baselines.

            rolling_window = (
                Window
                .partitionBy("symbol")
                .orderBy("open_time")
                .rowsBetween(-minutes, -1)
            )

            # PRICE STATISTICS

            return_count = F.count(
                "log_return_1m"
            ).over(rolling_window)

            return_mean = F.avg(
                "log_return_1m"
            ).over(rolling_window)

            return_std = F.stddev_samp(
                "log_return_1m"
            ).over(rolling_window)

            features = (
                features

                .withColumn(
                    f"volatility_{minutes}m",
                    F.when(
                        return_count == minutes,
                        return_std
                    )
                )

                .withColumn(
                    f"return_zscore_{minutes}m",
                    F.when(
                        (return_count == minutes)
                        & (return_std > 0)
                        & F.col("log_return_1m").isNotNull(),

                        (
                            F.col("log_return_1m")
                            - return_mean
                        ) / return_std
                    )
                )
            )

            # VOLUME STATISTICS

            volume_count = F.count(
                "base_volume"
            ).over(rolling_window)

            volume_mean = F.avg(
                "base_volume"
            ).over(rolling_window)

            volume_std = F.stddev_samp(
                "base_volume"
            ).over(rolling_window)

            features = features.withColumn(
                f"volume_zscore_{minutes}m",
                F.when(
                    (volume_count == minutes)
                    & (volume_std > 0),

                    (
                        F.col("base_volume")
                        - volume_mean
                    ) / volume_std
                )
            )

            # TRADE FREQUENCY STATISTICS

            trades_count = F.count(
                "trade_count"
            ).over(rolling_window)

            trades_mean = F.avg(
                "trade_count"
            ).over(rolling_window)

            trades_std = F.stddev_samp(
                "trade_count"
            ).over(rolling_window)

            features = features.withColumn(
                f"trades_zscore_{minutes}m",
                F.when(
                    (trades_count == minutes)
                    & (trades_std > 0),

                    (
                        F.col("trade_count")
                        - trades_mean
                    ) / trades_std
                )
            )

        # ----------------------------------------------------
        # STEP 12: REMOVE INTERNAL COLUMNS
        # ----------------------------------------------------

        helper_columns = [
            "previous_close",
            "previous_volume",
            "previous_trade_count"
        ]

        features = features.drop(*helper_columns)

        # ----------------------------------------------------
        # STEP 13: FEATURE INVENTORY
        # ----------------------------------------------------

        feature_columns = [
            "simple_return_1m",
            "log_return_1m",
            "abs_log_return",
            "volume_change_1m",
            "trades_change_1m",
            "taker_buy_ratio",
            "hour_utc",
            "hour_sin",
            "hour_cos"
        ]

        for minutes in WINDOWS:

            feature_columns.extend([
                f"volatility_{minutes}m",
                f"return_zscore_{minutes}m",
                f"volume_zscore_{minutes}m",
                f"trades_zscore_{minutes}m"
            ])

        # ----------------------------------------------------
        # STEP 14: FEATURE VALIDATION
        # ----------------------------------------------------

        print("\nVALIDATING GENERATED FEATURES...")

        # Materialize the feature table on disk instead of keeping the
        # full 1M+ row DataFrame in the JVM heap. Repartitioning AFTER the
        # window calculations distributes the Delta write across smaller
        # tasks without changing the rolling-window semantics.
        features = (
            features
            .repartition(OUTPUT_PARTITIONS)
            .persist(StorageLevel.DISK_ONLY)
        )

        print(
            "Materializing features to disk "
            f"({OUTPUT_PARTITIONS} partitions)..."
        )

        feature_rows = features.count()

        feature_duplicate_groups = (
            features
            .groupBy("symbol", "open_time")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        invalid_conditions = [
            (
                F.isnan(F.col(column).cast("double"))
                |
                F.col(column).cast("double").isin(
                    float("inf"),
                    float("-inf")
                )
            )
            for column in feature_columns
        ]

        invalid_feature_expression = reduce(
            or_,
            invalid_conditions
        )

        invalid_feature_rows = (
            features
            .filter(invalid_feature_expression)
            .count()
        )

        feature_checks = {
            "feature_row_count": (
                feature_rows == EXPECTED_TOTAL_ROWS
            ),

            "no_duplicate_feature_keys": (
                feature_duplicate_groups == 0
            ),

            "no_invalid_feature_values": (
                invalid_feature_rows == 0
            )
        }

        for name, passed in feature_checks.items():
            print(
                f"{name}: "
                f"{'PASS' if passed else 'FAIL'}"
            )

        if not all(feature_checks.values()):
            raise RuntimeError(
                "Feature validation failed."
            )

        # ----------------------------------------------------
        # STEP 15: SAVE DELTA LAKE DATASET
        # ----------------------------------------------------

        print("\nWRITING DELTA FEATURE DATASET...")

        features.write \
            .format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .option("maxRecordsPerFile", MAX_RECORDS_PER_FILE) \
            .partitionBy("symbol") \
            .save(str(DELTA_OUTPUT))

        # ----------------------------------------------------
        # STEP 16: VERIFY DELTA PERSISTENCE
        # ----------------------------------------------------

        print("Verifying Delta persistence...")

        verified = (
            spark.read
            .format("delta")
            .load(str(DELTA_OUTPUT))
        )

        delta_rows = verified.count()

        feature_checks["delta_row_count"] = (
            delta_rows == EXPECTED_TOTAL_ROWS
        )

        print(
            f"Delta rows verified: {delta_rows:,}"
        )
        print(
            "delta_row_count: "
            f"{'PASS' if feature_checks['delta_row_count'] else 'FAIL'}"
        )

        if not feature_checks["delta_row_count"]:
            raise RuntimeError(
                "Delta persistence validation failed: "
                f"expected {EXPECTED_TOTAL_ROWS:,} rows, "
                f"found {delta_rows:,}."
            )

        # ----------------------------------------------------
        # STEP 17: GENERATE FEATURE SUMMARY
        # ----------------------------------------------------

        print("\nGENERATING FEATURE SUMMARY...")

        summary = (
            features
            .groupBy("symbol")
            .agg(
                F.count("*").alias("row_count"),

                F.count(
                    "simple_return_1m"
                ).alias("valid_return_rows"),

                F.avg(
                    "abs_log_return"
                ).alias("mean_abs_log_return"),

                F.stddev_samp(
                    "log_return_1m"
                ).alias("stddev_log_return"),

                F.avg(
                    "base_volume"
                ).alias("mean_base_volume"),

                F.avg(
                    "quote_volume"
                ).alias("mean_quote_volume"),

                F.avg(
                    "trade_count"
                ).alias("mean_trade_count"),

                F.avg(
                    "taker_buy_ratio"
                ).alias("mean_taker_buy_ratio"),

                F.count(
                    "return_zscore_5m"
                ).alias("valid_return_zscore_5m"),

                F.count(
                    "volume_zscore_5m"
                ).alias("valid_volume_zscore_5m"),

                F.count(
                    "trades_zscore_5m"
                ).alias("valid_trades_zscore_5m")
            )
            .orderBy("symbol")
        )

        REPORT_ROOT.mkdir(
            parents=True,
            exist_ok=True
        )

        summary.toPandas().to_csv(
            SUMMARY_PATH,
            index=False
        )

        # ----------------------------------------------------
        # STEP 18: FEATURE NULL AUDIT
        # ----------------------------------------------------

        null_counts = features.agg(
            *[
                F.sum(
                    F.when(
                        F.col(column).isNull(),
                        1
                    ).otherwise(0)
                ).alias(column)
                for column in feature_columns
            ]
        ).first().asDict()

        null_counts = {
            key: count_as_int(value)
            for key, value in null_counts.items()
        }

        # Nulls during rolling-window warm-up
        # are expected and are not treated as errors.

        # ----------------------------------------------------
        # STEP 19: SAVE AUDIT REPORT
        # ----------------------------------------------------

        feature_status = (
            "PASS"
            if all(feature_checks.values())
            else "FAIL"
        )

        audit = {

            "analysis": "Binance Market Feature Engineering",

            "period": "2025-12 to 2026-11",

            "interval": "1m",

            "symbols": SYMBOLS,

            "input_files": len(input_files),

            "source_rows": total_rows,

            "row_counts": row_counts,

            "unique_timestamp_counts": unique_counts,

            "first_timestamp": first_timestamp,

            "last_timestamp": last_timestamp,

            "timestamp_unit": "microseconds",

            "rolling_windows_minutes": WINDOWS,

            "output_partitions": OUTPUT_PARTITIONS,

            "max_records_per_file": MAX_RECORDS_PER_FILE,

            "cache_storage_level": "DISK_ONLY",

            "rolling_baseline_excludes_current_observation": True,

            "rolling_volatility": (
                "Sample standard deviation of previous "
                "log returns"
            ),

            "zscore_definition": (
                "Current observation compared with "
                "previous rolling observations"
            ),

            "return_units": "decimal fractions",

            "feature_count": len(feature_columns),

            "feature_columns": feature_columns,

            "feature_rows": feature_rows,

            "feature_null_counts": null_counts,

            "invalid_feature_rows": invalid_feature_rows,

            "duplicate_feature_groups": (
                feature_duplicate_groups
            ),

            "delta_output": str(DELTA_OUTPUT),

            "delta_rows_verified": delta_rows,

            "summary_csv": str(SUMMARY_PATH),

            "data_quality_checks": quality_checks,

            "feature_checks": feature_checks,

            "quality_status": (
                "PASS"
                if all(quality_checks.values())
                else "FAIL"
            ),

            "feature_status": feature_status
        }

        save_json(AUDIT_PATH, audit)

        # ----------------------------------------------------
        # STEP 20: FINAL REPORT
        # ----------------------------------------------------

        print("\n" + "=" * 65)
        print("FEATURE ENGINEERING RESULTS")
        print("=" * 65)

        print(f"Input rows: {total_rows:,}")
        print(f"Feature rows: {feature_rows:,}")
        print(f"Delta rows: {delta_rows:,}")

        print(f"Feature columns: {len(feature_columns)}")

        print(f"Rolling windows: {WINDOWS}")

        print("\nFEATURE FAMILIES:")

        print("- Price features")
        print("- Volume features")
        print("- Trading frequency features")
        print("- Market pressure and time features")

        print("\nREPORTS:")

        print("Delta:", DELTA_OUTPUT)
        print("Summary:", SUMMARY_PATH)
        print("Audit:", AUDIT_PATH)

        if not all(feature_checks.values()):
            raise RuntimeError(
                "Final feature validation failed."
            )

        print("\nFEATURE_ENGINEERING_STATUS: PASS")

        print("=" * 65)

        features.unpersist(blocking=True)
        features = None

    finally:

        if features is not None:
            features.unpersist(blocking=True)

        if spark is not None:
            spark.stop()

        print("\nSpark session stopped.")


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    main()
