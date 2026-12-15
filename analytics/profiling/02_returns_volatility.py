
"""
Binance Market Anomaly Detection
Phase 2 - Historical Data Profiling

Step 2.7.4: Returns & Volatility Analysis

Assets:
    BTCUSDT
    ETHUSDT

Input:
    12 months of Binance Spot 1-minute klines.

Outputs:
    1. Returns and volatility summary (CSV)
    2. Row-level enriched features (Delta Lake Silver)
"""

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    DoubleType
)


# ============================================================
# 1. CONFIGURATION
# ============================================================

INPUT_PATH = (
    "/home/jovyan/work/data/raw/binance/"
    "spot/klines/1m/monthly"
)

FEATURES_PATH = (
    "/home/jovyan/work/data/silver/"
    "returns_volatility"
)

SUMMARY_PATH = (
    "/home/jovyan/work/docs/profiling/"
    "returns_volatility"
)

EXPECTED_COUNTS = {
    "BTCUSDT": 525_600,
    "ETHUSDT": 525_600
}

EXPECTED_TOTAL = sum(EXPECTED_COUNTS.values())


# ============================================================
# 2. BINANCE KLINES SCHEMA
# ============================================================

schema = StructType([

    StructField("open_time", LongType(), False),

    StructField("open", DoubleType(), False),

    StructField("high", DoubleType(), False),

    StructField("low", DoubleType(), False),

    StructField("close", DoubleType(), False),

    StructField("volume", DoubleType(), False),

    StructField("close_time", LongType(), False),

    StructField("quote_asset_volume", DoubleType(), False),

    StructField("number_of_trades", LongType(), False),

    StructField("taker_buy_base_asset_volume", DoubleType(), False),

    StructField("taker_buy_quote_asset_volume", DoubleType(), False),

    StructField("ignore", DoubleType(), False)

])


# ============================================================
# 3. SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder

    .appName("BinanceReturnsVolatilityAnalysis")

    .config(
        "spark.sql.session.timeZone",
        "UTC"
    )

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
        "8"
    )

    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


try:

    print("=" * 65)
    print("BINANCE RETURNS & VOLATILITY ANALYSIS")
    print("=" * 65)


    # ========================================================
    # 4. LOAD HISTORICAL DATA
    # ========================================================

    print("\n[1/11] Loading historical data...")

    df = (
        spark.read

        .schema(schema)

        .option("header", "false")

        .option("mode", "FAILFAST")

        .option("recursiveFileLookup", "true")

        .option("pathGlobFilter", "*.csv")

        .csv(INPUT_PATH)
    )

    df = df.withColumn(
        "_source_file",
        F.input_file_name()
    )


    # ========================================================
    # 5. IDENTIFY TRADING SYMBOL
    # ========================================================

    print("\n[2/11] Identifying trading symbols...")

    df = (
        df.withColumn(
            "symbol",

            F.when(
                F.col("_source_file").contains("/BTCUSDT/"),
                "BTCUSDT"
            )

            .when(
                F.col("_source_file").contains("/ETHUSDT/"),
                "ETHUSDT"
            )

            .otherwise(None)
        )
    )

    unknown_symbols = (
        df.filter(
            F.col("symbol").isNull()
        )
        .limit(1)
        .count()
    )

    if unknown_symbols > 0:

        raise ValueError(
            "Unknown trading symbol detected."
        )


    # ========================================================
    # 6. VALIDATE HISTORICAL ROW COUNTS
    # ========================================================

    print("\n[3/11] Validating historical row counts...")

    counts = {
        row["symbol"]: row["count"]

        for row in (
            df.groupBy("symbol")
            .count()
            .collect()
        )
    }

    print("\nHISTORICAL ROW COUNTS:")

    for symbol, count in sorted(counts.items()):

        print(f"{symbol}: {count:,}")

    if counts != EXPECTED_COUNTS:

        raise RuntimeError(
            f"Unexpected historical counts: {counts}"
        )

    print("\nHISTORICAL_DATA_VALIDATED")


    # ========================================================
    # 7. CALCULATE RETURNS
    # ========================================================

    print("\n[4/11] Calculating returns...")

    window_order = (
        Window

        .partitionBy("symbol")

        .orderBy("open_time")
    )

    df = df.withColumn(
        "previous_close",

        F.lag("close", 1).over(window_order)
    )

    df = (

        df

        .withColumn(
            "simple_return",

            F.col("close") / F.col("previous_close") - 1
        )

        .withColumn(
            "log_return",

            F.log(
                F.col("close") / F.col("previous_close")
            )
        )

        .withColumn(
            "absolute_return",

            F.abs(F.col("simple_return"))
        )

        .withColumn(
            "absolute_log_return",

            F.abs(F.col("log_return"))
        )

    )


    # ========================================================
    # 8. CALCULATE ROLLING VOLATILITY
    # ========================================================

    print("\n[5/11] Calculating rolling volatility...")

    window_15m = (

        Window

        .partitionBy("symbol")

        .orderBy("open_time")

        .rowsBetween(-14, 0)
    )

    window_60m = (

        Window

        .partitionBy("symbol")

        .orderBy("open_time")

        .rowsBetween(-59, 0)
    )

    df = (

        df

        .withColumn(
            "count_returns_15m",

            F.count("log_return").over(window_15m)
        )

        .withColumn(
            "count_returns_60m",

            F.count("log_return").over(window_60m)
        )

        .withColumn(
            "rolling_volatility_15m",

            F.when(

                F.col("count_returns_15m") == 15,

                F.stddev_samp("log_return").over(window_15m)

            )
        )

        .withColumn(
            "rolling_volatility_60m",

            F.when(

                F.col("count_returns_60m") == 60,

                F.stddev_samp("log_return").over(window_60m)

            )
        )

    )


    # ========================================================
    # 9. GENERATE DESCRIPTIVE SUMMARY
    # ========================================================

    print("\n[6/11] Generating statistical summary...")

    summary = (

        df

        .groupBy("symbol")

        .agg(

            F.count("*").alias("candle_count"),

            F.count(
                "simple_return"
            ).alias("valid_returns"),

            (

                F.avg("simple_return") * 100

            ).alias("mean_simple_return_pct"),

            (

                F.expr(
                    "percentile_approx("
                    "simple_return, 0.5, 10000)"
                ) * 100

            ).alias("median_simple_return_pct"),

            (

                F.stddev_samp("simple_return") * 100

            ).alias("stddev_simple_return_pct"),

            (

                F.avg("absolute_return") * 100

            ).alias("mean_absolute_return_pct"),

            (

                F.max("absolute_return") * 100

            ).alias("max_absolute_return_pct"),

            (

                F.avg("log_return") * 100

            ).alias("mean_log_return_pct"),

            (

                F.stddev_samp("log_return") * 100

            ).alias("stddev_log_return_pct"),

            (

                F.avg(
                    "rolling_volatility_15m"
                ) * 100

            ).alias("mean_rolling_volatility_15m_pct"),

            (

                F.max(
                    "rolling_volatility_15m"
                ) * 100

            ).alias("max_rolling_volatility_15m_pct"),

            (

                F.avg(
                    "rolling_volatility_60m"
                ) * 100

            ).alias("mean_rolling_volatility_60m_pct"),

            (

                F.max(
                    "rolling_volatility_60m"
                ) * 100

            ).alias("max_rolling_volatility_60m_pct")

        )

        .orderBy("symbol")
    )

    print("\nRETURNS AND VOLATILITY SUMMARY:")

    summary.show(
        truncate=False,
        vertical=True
    )


    # ========================================================
    # 10. VALIDATE CALCULATED FEATURES
    # ========================================================

    print("\n[7/11] Validating calculated features...")

    expected_returns = {
        "BTCUSDT": 525_599,
        "ETHUSDT": 525_599
    }

    return_counts = {

        row["symbol"]: row["valid_returns"]

        for row in summary.collect()

    }

    for symbol, expected in expected_returns.items():

        actual = return_counts.get(symbol, 0)

        print(
            f"{symbol}: "
            f"{actual:,} valid returns"
        )

        if actual != expected:

            raise RuntimeError(
                f"Invalid return count for {symbol}"
            )


    invalid_returns = (

        df.filter(

            F.col("simple_return").isNotNull()

            & (

                F.isnan("simple_return")

                | F.isnan("log_return")

                | (
                    F.abs(F.col("simple_return"))
                    == float("inf")
                )

                | (
                    F.abs(F.col("log_return"))
                    == float("inf")
                )

            )

        )

        .limit(1)

        .count()

    )

    if invalid_returns > 0:

        raise RuntimeError(
            "Invalid or infinite return values detected."
        )

    print("RETURNS_VALIDATED")


    # ========================================================
    # 11. CREATE SILVER FEATURE DATASET
    # ========================================================

    print("\n[8/11] Preparing Silver feature dataset...")

    features = df.select(

        "symbol",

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

        "taker_buy_quote_asset_volume",

        "simple_return",

        "log_return",

        "absolute_return",

        "absolute_log_return",

        "rolling_volatility_15m",

        "rolling_volatility_60m"

    )


    # ========================================================
    # 12. WRITE DELTA SILVER TABLE
    # ========================================================

    print("\n[9/11] Saving features in Delta Lake Silver...")

    (

        features.write

        .format("delta")

        .mode("overwrite")

        .partitionBy("symbol")

        .save(FEATURES_PATH)

    )

    print("\nSILVER FEATURES SAVED:")
    print(FEATURES_PATH)


    # ========================================================
    # 13. READ BACK AND VALIDATE DELTA TABLE
    # ========================================================

    print("\n[10/11] Verifying saved Delta dataset...")

    saved_features = (

        spark.read

        .format("delta")

        .load(FEATURES_PATH)

    )

    saved_counts = {

        row["symbol"]: row["count"]

        for row in (

            saved_features

            .groupBy("symbol")

            .count()

            .collect()

        )

    }

    print("\nSILVER ROW COUNTS:")

    for symbol, count in sorted(saved_counts.items()):

        print(f"{symbol}: {count:,}")

    if saved_counts != EXPECTED_COUNTS:

        raise RuntimeError(
            f"Silver validation failed: {saved_counts}"
        )

    total_saved = saved_features.count()

    print(f"\nTOTAL SILVER ROWS: {total_saved:,}")

    if total_saved != EXPECTED_TOTAL:

        raise RuntimeError(
            f"Expected {EXPECTED_TOTAL}, got {total_saved}"
        )

    required_columns = {

        "symbol",

        "open_time",

        "simple_return",

        "log_return",

        "absolute_return",

        "absolute_log_return",

        "rolling_volatility_15m",

        "rolling_volatility_60m"

    }

    missing_columns = (
        required_columns - set(saved_features.columns)
    )

    if missing_columns:

        raise RuntimeError(
            f"Missing Silver columns: {missing_columns}"
        )

    print("\nSILVER_FEATURES_VALIDATED")


    # ========================================================
    # 14. SAVE SUMMARY CSV REPORT
    # ========================================================

    print("\n[11/11] Saving summary report...")

    (

        summary

        .coalesce(1)

        .write

        .mode("overwrite")

        .option("header", "true")

        .csv(SUMMARY_PATH)

    )

    print("\nSUMMARY REPORT SAVED:")
    print(SUMMARY_PATH)


    # ========================================================
    # 15. FINAL STATUS
    # ========================================================

    print("\n" + "=" * 65)

    print("RETURNS & VOLATILITY ANALYSIS SUCCESSFUL")

    print("=" * 65)

    print(f"BTCUSDT: {saved_counts['BTCUSDT']:,} rows")

    print(f"ETHUSDT: {saved_counts['ETHUSDT']:,} rows")

    print(f"TOTAL: {total_saved:,} rows")

    print("FORMAT: DELTA LAKE")

    print("LAYER: SILVER")

    print("STATUS: PASS")

    print("\nRETURNS_VOLATILITY_ANALYSIS_COMPLETED")

finally:

    # Spark must always stop AFTER all processing.
    spark.stop()

    print("\nSpark session stopped.")
