
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("InspectLowStdScoredRows")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

scored = spark.read.format("delta").load(
    "/home/jovyan/lakehouse/gold/anomaly_detection/scored"
)

columns_to_inspect = [
    "symbol",
    "open_time",
    "return_zscore_60m",
    "volume_zscore_15m",
    "volume_zscore_60m",
    "trades_zscore_15m",
    "trades_zscore_60m",
    "rule_score",
    "rule_alert",
    "iforest_score",
    "iforest_alert",
    "kmeans_distance_score",
    "kmeans_alert",
]

available = [
    c for c in columns_to_inspect
    if c in scored.columns
]

print("\n===== AVAILABLE COLUMNS =====")
print(available)

print("\n===== AUGUST 16 LOW-STD OBSERVATIONS =====")

(
    scored
    .filter(
        (F.col("symbol") == "BTCUSDT")
        & (
            F.col("open_time")
            >= F.to_timestamp(
                F.lit("2026-08-16 09:31:00")
            )
        )
        & (
            F.col("open_time")
            <= F.to_timestamp(
                F.lit("2026-08-16 09:34:00")
            )
        )
    )
    .select(*available)
    .orderBy("open_time")
    .show(20, truncate=False)
)

spark.stop()
