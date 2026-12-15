
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    DoubleType
)

# ==========================================
# 1. CONFIGURATION
# ==========================================

INPUT_PATH = (
    "/home/jovyan/work/data/raw/binance/"
    "spot/klines/1m/monthly/*/*/*.csv"
)

OUTPUT_PATH = (
    "/home/jovyan/work/docs/profiling/"
    "descriptive_statistics"
)

EXPECTED_COUNTS = {
    "BTCUSDT": 525_600,
    "ETHUSDT": 525_600
}

# ==========================================
# 2. EXPLICIT DATA SCHEMA
# ==========================================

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

# ==========================================
# 3. SPARK SESSION
# ==========================================

spark = (
    SparkSession.builder
    .appName("BinanceDescriptiveStatistics")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("=" * 60)
print("BINANCE DATA PROFILING")
print("DESCRIPTIVE STATISTICS")
print("=" * 60)

# ==========================================
# 4. LOAD HISTORICAL DATA
# ==========================================

df = (
    spark.read
    .schema(schema)
    .option("header", "false")
    .option("mode", "FAILFAST")
    .csv(INPUT_PATH)
)

# ==========================================
# 5. IDENTIFY TRADING SYMBOL
# ==========================================

df = (
    df.withColumn("_source_file", F.input_file_name())
    .withColumn(
        "symbol",
        F.when(
            F.col("_source_file").contains("/BTCUSDT/"),
            "BTCUSDT"
        ).when(
            F.col("_source_file").contains("/ETHUSDT/"),
            "ETHUSDT"
        )
    )
)

# ==========================================
# 6. CHECK SYMBOL IDENTIFICATION
# ==========================================

unknown_symbols = (
    df.filter(F.col("symbol").isNull())
    .limit(1)
    .count()
)

if unknown_symbols:
    raise ValueError("Unknown trading symbol detected.")

# ==========================================
# 7. DESCRIPTIVE STATISTICS
# ==========================================

numeric_columns = [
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

aggregations = [
    F.count("*").alias("row_count")
]

for column in numeric_columns:

    aggregations.extend([
        F.min(column).alias(f"{column}_min"),
        F.max(column).alias(f"{column}_max"),
        F.avg(column).alias(f"{column}_mean"),
        F.stddev_samp(column).alias(f"{column}_stddev")
    ])

# Median for the most important market indicators

for column in [
    "close",
    "volume",
    "quote_asset_volume",
    "number_of_trades"
]:

    aggregations.append(
        F.percentile_approx(
            column,
            0.5,
            10000
        ).alias(f"{column}_median")
    )

# ==========================================
# 8. AGGREGATE BY SYMBOL
# ==========================================

stats = (
    df.groupBy("symbol")
    .agg(*aggregations)
    .orderBy("symbol")
)

results = stats.collect()

actual_counts = {
    row["symbol"]: row["row_count"]
    for row in results
}

print("\nROW COUNTS:")

for symbol, count in sorted(actual_counts.items()):
    print(f"{symbol}: {count:,}")

if actual_counts != EXPECTED_COUNTS:
    raise RuntimeError(
        f"Unexpected row counts: {actual_counts}"
    )

# ==========================================
# 9. DISPLAY STATISTICS
# ==========================================

print("\nDESCRIPTIVE STATISTICS:")

stats.show(
    truncate=False,
    vertical=True
)

# ==========================================
# 10. SAVE PROFILING REPORT
# ==========================================

(
    stats.coalesce(1)
    .write
    .mode("overwrite")
    .option("header", "true")
    .csv(OUTPUT_PATH)
)

print("\nREPORT SAVED:")
print(OUTPUT_PATH)

print("\nDESCRIPTIVE_PROFILING_COMPLETED")

spark.stop()
