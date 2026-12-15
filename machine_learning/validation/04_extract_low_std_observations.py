from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("ExtractAllLowStdObservations")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = spark.read.format("delta").load(
    "/home/jovyan/lakehouse/silver/market_features"
)

window = (
    Window.partitionBy("symbol")
    .orderBy("open_time")
    .rowsBetween(-60, -1)
)

audit = (
    df.select(
        "symbol", "open_time", "log_return_1m",
        "open", "high", "low", "close",
        "base_volume", "trade_count"
    )
    .withColumn(
        "past_count",
        F.count("log_return_1m").over(window)
    )
    .withColumn(
        "past_mean",
        F.avg("log_return_1m").over(window)
    )
    .withColumn(
        "past_std",
        F.stddev_samp("log_return_1m").over(window)
    )
    .withColumn(
        "recomputed_zscore",
        (F.col("log_return_1m") - F.col("past_mean"))
        / F.col("past_std")
    )
)

low_std = audit.filter(
    (F.col("past_count") == 60)
    & (F.col("past_std") > 0)
    & (F.col("past_std") < 0.000001)
)

print("\n===== LOW STANDARD DEVIATION COUNTS =====")

low_std.groupBy("symbol").count().show()

print("\n===== ALL LOW STANDARD DEVIATION OBSERVATIONS =====")

(
    low_std
    .select(
        "symbol",
        F.date_format(
            "open_time", "yyyy-MM-dd HH:mm:ss"
        ).alias("open_time_utc"),
        "log_return_1m",
        "past_mean",
        "past_std",
        "recomputed_zscore",
        "open", "high", "low", "close",
        "base_volume", "trade_count"
    )
    .orderBy("symbol", "open_time_utc")
    .show(100, truncate=False)
)

spark.stop()
