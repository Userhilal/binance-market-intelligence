
from datetime import datetime, timedelta

from pyspark.sql import SparkSession, functions as F

DATA_PATH = "/home/jovyan/lakehouse/silver/market_features"

EVENTS = [
    ("BTCUSDT", "2026-01-24 13:59:00"),
    ("BTCUSDT", "2026-08-16 09:34:00"),
    ("ETHUSDT", "2026-07-06 21:09:00"),
]

spark = (
    SparkSession.builder
    .appName("BinanceExtremeEventInspection")
    .getOrCreate()
)

try:
    df = spark.read.format("delta").load(DATA_PATH)

    print("\n===== DATASET SCHEMA =====")
    df.printSchema()

    field = next(f for f in df.schema.fields if f.name == "open_time")
    dtype = field.dataType.simpleString()

    if dtype.startswith("timestamp"):
        event_time = F.col("open_time").cast("timestamp")

    elif dtype in ("long", "bigint", "integer", "int"):
        maximum = df.agg(
            F.max(F.abs("open_time"))
        ).first()[0]

        if maximum > 1e14:
            event_time = F.expr("timestamp_micros(open_time)")
        elif maximum > 1e11:
            event_time = F.expr("timestamp_millis(open_time)")
        else:
            event_time = F.to_timestamp(
                F.from_unixtime("open_time")
            )
    else:
        event_time = F.to_timestamp("open_time")

    df = df.withColumn("_event_time", event_time)

    preferred_columns = [
        "open", "high", "low", "close",
        "base_volume", "quote_volume",
        "number_of_trades", "trade_count",
        "taker_buy_base_volume",
        "taker_buy_quote_volume",
        "log_return_1m",
        "volatility_5m",
        "volatility_15m",
        "volatility_60m",
        "return_zscore_5m",
        "return_zscore_15m",
        "return_zscore_60m",
        "volume_zscore_15m",
        "volume_zscore_60m",
        "trades_zscore_15m",
        "trades_zscore_60m",
    ]

    available = [
        c for c in preferred_columns if c in df.columns
    ]

    print("\nAvailable diagnostic columns:", available)

    for symbol, timestamp in EVENTS:

        event = datetime.strptime(
            timestamp, "%Y-%m-%d %H:%M:%S"
        )

        start = event - timedelta(minutes=5)
        end = event + timedelta(minutes=5)

        print("\n" + "=" * 75)
        print(f"EVENT: {symbol} | {timestamp} UTC")
        print("=" * 75)

        result = (
            df.filter(
                (F.col("symbol") == symbol)
                & F.col("_event_time").between(
                    F.lit(start).cast("timestamp"),
                    F.lit(end).cast("timestamp")
                )
            )
            .select(
                "symbol",
                F.col("_event_time").alias("open_time_utc"),
                *available
            )
            .orderBy("open_time_utc")
        )

        result.show(30, truncate=False)

finally:
    spark.stop()
