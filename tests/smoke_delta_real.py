import sys
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import lit

mode = sys.argv[1]
path = sys.argv[2]

spark = (
    SparkSession.builder
    .appName("BinanceRealDeltaValidation")
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

schema = """
open_time LONG,
open DOUBLE,
high DOUBLE,
low DOUBLE,
close DOUBLE,
volume DOUBLE,
close_time LONG,
quote_asset_volume DOUBLE,
number_of_trades LONG,
taker_buy_base_asset_volume DOUBLE,
taker_buy_quote_asset_volume DOUBLE,
ignore DOUBLE
"""

root = Path(
    "/home/jovyan/work/data/raw/binance/"
    "spot/klines/1m/monthly/2025-12"
)

try:
    frames = []

    for symbol in ("BTCUSDT", "ETHUSDT"):
        file = root / symbol / f"{symbol}-1m-2025-12.csv"

        assert file.is_file(), str(file)

        df = (
            spark.read
            .schema(schema)
            .option("header", "false")
            .option("mode", "FAILFAST")
            .csv(str(file))
            .orderBy("open_time")
            .limit(120)
            .withColumn("symbol", lit(symbol))
        )

        frames.append(df)

    source = frames[0].unionByName(frames[1])

    assert source.count() == 240

    if mode == "write":
        source.write.format("delta").mode("errorifexists").save(path)
        print("DELTA_WRITE_PASSED")

    elif mode != "read":
        raise ValueError("Invalid mode")

    stored = spark.read.format("delta").load(path)
    stored = stored.select(*source.columns)

    counts = {
        row["symbol"]: row["count"]
        for row in stored.groupBy("symbol").count().collect()
    }

    assert counts == {"BTCUSDT": 120, "ETHUSDT": 120}

    assert source.exceptAll(stored).count() == 0
    assert stored.exceptAll(source).count() == 0
    assert Path(path, "_delta_log").is_dir()

    stored.groupBy("symbol").count().show()

    spark.sql(
        f"DESCRIBE HISTORY delta.`{path}`"
    ).select("version", "timestamp", "operation").show()

    print("REAL_DATA_COMPARISON_PASSED")
    print("DELTA_LOG_PASSED")

    if mode == "read":
        print("DELTA_PERSISTENCE_TEST_PASSED")
    else:
        print("REAL_DELTA_TEST_PASSED")

finally:
    spark.stop()
