"""Score recovered minutes without publishing delayed observations as live alerts."""
from importlib import import_module
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

pipeline = import_module("streaming.spark.03_run_phase6_pipeline")
GOLD = Path("/home/jovyan/lakehouse/gold")


def main():
    config = pipeline._load_project_config("config/anomaly_detection.json")
    bundles = pipeline._load_models("models/anomaly_detection", config["symbols"])
    spark = (SparkSession.builder.appName("BinanceRecoveryScores")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        candles = (spark.read.format("delta").load(str(GOLD / "binance_unified_candles"))
                   .where(F.col("data_origin") == "exchange_backfill"))
        features = pipeline._compute_features(candles, candles.select("symbol", "open_time"), config).persist()
        models = {s: spark.sparkContext.broadcast(b) for s, b in bundles.items()}
        scores = pipeline.score_features(spark, features, models)
        if scores is None:
            raise ValueError("No eligible backfill minutes. Refresh requires 62 consecutive candles.")
        alerts = scores.filter("anomaly_alert")
        for name, df in (("scores", scores), ("alerts", alerts)):
            df.write.format("delta").mode("overwrite").save(str(GOLD / f"binance_recovered_{name}"))
            print("EXCHANGE_BACKFILL", name, df.count())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
