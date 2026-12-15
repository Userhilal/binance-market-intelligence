
import argparse

from pyspark.sql import SparkSession, functions as F

TOPIC = "binance.trades.realtime.v1"
KAFKA_SERVER = "kafka:19092"

BRONZE_PATH = (
    "/home/jovyan/lakehouse/bronze/binance_trades_realtime"
)

CHECKPOINT_PATH = (
    "/home/jovyan/lakehouse/checkpoints/binance_trades_realtime"
)

parser = argparse.ArgumentParser()
parser.add_argument(
    "--available-now",
    action="store_true",
    help="Process available Kafka messages and stop"
)
args = parser.parse_args()

spark = (
    SparkSession.builder
    .appName("BinanceKafkaToDeltaBronze")
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

try:
    print("STARTING BINANCE KAFKA TO DELTA BRONZE")

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVER)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", "10000")
        .load()
    )

    raw = kafka_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_json"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingestion_timestamp")
    )

    bronze = (
        raw
        .withColumn(
            "symbol",
            F.get_json_object("raw_json", "$.symbol")
        )
        .withColumn(
            "trade_id",
            F.get_json_object("raw_json", "$.trade_id").cast("long")
        )
        .withColumn(
            "price",
            F.get_json_object("raw_json", "$.price")
        )
        .withColumn(
            "quantity",
            F.get_json_object("raw_json", "$.quantity")
        )
        .withColumn(
            "trade_time_ms",
            F.get_json_object(
                "raw_json", "$.trade_time_ms"
            ).cast("long")
        )
    )

    writer = (
        bronze.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_PATH)
    )

    if args.available_now:
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime="5 seconds")

    query = writer.start(BRONZE_PATH)

    print("STREAMING_QUERY_STARTED")
    print("Topic:", TOPIC)
    print("Bronze:", BRONZE_PATH)

    query.awaitTermination()

    if args.available_now:
        result = spark.read.format("delta").load(BRONZE_PATH)

        print("BRONZE_ROWS:", result.count())

        result.groupBy("symbol").count().show()
        result.groupBy("kafka_partition").count().show()

        print("KAFKA_TO_DELTA_BRONZE_PASSED")

finally:
    spark.stop()
