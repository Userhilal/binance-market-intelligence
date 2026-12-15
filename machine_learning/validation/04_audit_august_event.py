import json
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]

with open(ROOT / "config" / "anomaly_detection.json", encoding="utf-8") as f:
    config = json.load(f)

EVENT_US = 1786872840000000

spark = (
    SparkSession.builder
    .appName("BinanceAugustEventAudit")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    datasets = [
        ("FEATURES", "feature_delta_path"),
        ("SCORED", "scored_delta_path")
    ]

    wanted = [
        "symbol", "open_time", "open_time_us", "split",
        "close", "base_volume", "trade_count",
        "log_return_1m", "return_zscore_5m",
        "return_zscore_15m", "return_zscore_60m",
        "volume_zscore_15m", "volume_zscore_60m",
        "trades_zscore_15m", "trades_zscore_60m",
        "rule_score", "rule_alert",
        "iforest_score", "iforest_alert",
        "kmeans_distance_score", "kmeans_alert"
    ]

    for label, config_key in datasets:

        print("\n" + "=" * 70)
        print(label)
        print("=" * 70)

        path = config.get(config_key)

        if not path:
            print("Dataset path not configured:", config_key)
            continue

        df = spark.read.format("delta").load(path)

        if "open_time_us" not in df.columns:
            print("Missing open_time_us column")
            continue

        row = df.filter(
            (F.col("symbol") == "BTCUSDT")
            & (F.col("open_time_us") == EVENT_US)
        )

        print("Matching rows:", row.count())

        columns = [c for c in wanted if c in df.columns]

        row.select(*columns).show(
            truncate=False,
            vertical=True
        )

finally:
    spark.stop()
    print("\nEvent audit completed.")
