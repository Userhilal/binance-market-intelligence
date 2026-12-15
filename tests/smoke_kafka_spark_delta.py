
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

spark = (
    SparkSession.builder
    .appName("BinanceKafkaSparkDeltaTest")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

KAFKA_SERVER = "kafka:19092"
TOPIC = "binance.test.v1"

DELTA_PATH = "/home/jovyan/lakehouse/tests/kafka_delta"

CHECKPOINT_PATH = (
    "/home/jovyan/lakehouse/checkpoints/kafka_delta_test"
)

try:

    # 1. Read Kafka stream
    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVER)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .load()
    )

    print("KAFKA_STREAM_CREATED")

    # 2. Transform Kafka messages
    messages = kafka_df.select(
        col("key").cast("string").alias("key"),
        col("value").cast("string").alias("message"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        current_timestamp().alias("ingestion_time")
    )

    # 3. Write stream to Delta Lake
    query = (
        messages.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(availableNow=True)
        .start(DELTA_PATH)
    )

    query.awaitTermination()

    print("STREAMING_WRITE_PASSED")

    # 4. Read persisted data
    result = spark.read.format("delta").load(DELTA_PATH)

    result.orderBy("partition", "offset").show(
        truncate=False
    )

    # 5. Validate messages
    count = result.count()

    expected = {
        "BINANCE_CONNECTION_TEST",
        "KAFKA_PRODUCER_TEST",
        "KAFKA_STREAMING_READY"
    }

    received = {
        row.message
        for row in result.select("message").collect()
    }

    assert count == 3, f"Expected 3 rows, got {count}"
    assert received == expected, "Unexpected messages"

    print("Received messages:", count)
    print("KAFKA_SPARK_DELTA_TEST_PASSED")

finally:
    spark.stop()
