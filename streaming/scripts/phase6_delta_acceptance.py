from pyspark.sql import SparkSession

spark = SparkSession.builder.appName(
    "Phase6ReadOnlyAcceptance"
).getOrCreate()

tables = {
    "BRONZE": "/home/jovyan/lakehouse/bronze/binance_trades_realtime_v3",
    "SILVER": "/home/jovyan/lakehouse/silver/binance_trades_realtime_v3",
    "GOLD_CANDLES": "/home/jovyan/lakehouse/gold/binance_candles_1m_v3",
    "GOLD_SCORES": "/home/jovyan/lakehouse/gold/binance_anomaly_scores_v3",
    "GOLD_ALERTS": "/home/jovyan/lakehouse/gold/binance_anomaly_alerts_v3"
}

for name, path in tables.items():
    print("\n==========", name, "==========")
    try:
        df = spark.read.format("delta").load(path)
        print("ROWS:", df.count())
        print("COLUMNS:", df.columns)

        if "symbol" in df.columns:
            df.groupBy("symbol").count().show(truncate=False)

        df.show(3, truncate=False)

    except Exception as exc:
        print("READ_ERROR:", repr(exc))

spark.stop()
