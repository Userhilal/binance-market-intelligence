
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    input_file_name,
    when,
    lit
)
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    DoubleType
)


# ==========================================
# CONFIGURATION
# ==========================================

INPUT_PATH = (
    "/home/jovyan/work/data/raw/binance/"
    "spot/klines/1m/monthly/*/*/*.csv"
)

EXPECTED_TOTAL = 1_051_200

EXPECTED_SYMBOLS = {
    "BTCUSDT": 525_600,
    "ETHUSDT": 525_600
}


# ==========================================
# EXPLICIT SCHEMA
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

    StructField(
        "taker_buy_base_asset_volume",
        DoubleType(),
        False
    ),

    StructField(
        "taker_buy_quote_asset_volume",
        DoubleType(),
        False
    ),

    StructField("ignore", DoubleType(), False)

])


# ==========================================
# SPARK SESSION
# ==========================================

spark = (
    SparkSession.builder
    .appName("BinanceHistoricalDataSmokeTest")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


# ==========================================
# LOAD CSV FILES
# ==========================================

print("\nLoading Binance historical data...")

df = (
    spark.read
    .schema(schema)
    .option("header", "false")
    .option("mode", "FAILFAST")
    .csv(INPUT_PATH)
)


# ==========================================
# IDENTIFY SYMBOL
# ==========================================

df = (
    df.withColumn("_source_file", input_file_name())
    .withColumn(
        "symbol",
        when(
            col("_source_file").contains("/BTCUSDT/"),
            lit("BTCUSDT")
        )
        .when(
            col("_source_file").contains("/ETHUSDT/"),
            lit("ETHUSDT")
        )
    )
)


# ==========================================
# DATA VALIDATION
# ==========================================

print("\nDataset schema:")
df.printSchema()

total_rows = df.count()

print(f"\nTotal rows: {total_rows:,}")

symbol_counts = {
    row["symbol"]: row["count"]
    for row in (
        df.groupBy("symbol")
        .count()
        .collect()
    )
}

print("\nRows per symbol:")

for symbol, count in sorted(symbol_counts.items()):
    print(f"{symbol}: {count:,}")


# ==========================================
# ASSERTIONS
# ==========================================

if total_rows != EXPECTED_TOTAL:
    raise RuntimeError(
        f"Expected {EXPECTED_TOTAL}, got {total_rows}"
    )

if symbol_counts != EXPECTED_SYMBOLS:
    raise RuntimeError(
        f"Unexpected symbol counts: {symbol_counts}"
    )


# ==========================================
# SAMPLE
# ==========================================

print("\nSample records:")

df.select(
    "symbol",
    "open_time",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "number_of_trades"
).show(5, truncate=False)


print("\nSPARK_HISTORICAL_READ_PASSED")

spark.stop()
