#!/usr/bin/env python3
"""Ingest Binance trade events from Kafka into a Delta Lake Bronze table."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

TRADE_SCHEMA = StructType(
    [
        StructField("schema_version", IntegerType(), True),
        StructField("source", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("symbol", StringType(), True),
        StructField("trade_id", LongType(), True),
        StructField("event_time_ms", LongType(), True),
        StructField("trade_time_ms", LongType(), True),
        StructField("price", StringType(), True),
        StructField("quantity", StringType(), True),
        StructField("quote_quantity", StringType(), True),
        StructField("buyer_maker", BooleanType(), True),
        StructField("stream", StringType(), True),
        StructField("received_at_utc", StringType(), True),
    ]
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-bootstrap-servers", default="kafka:19092")
    parser.add_argument("--topic", default="binance.trades.realtime.v1")
    parser.add_argument(
        "--delta-path",
        default="/home/jovyan/lakehouse/bronze/binance_trades_realtime_v2",
    )
    parser.add_argument(
        "--checkpoint-path",
        default="/home/jovyan/lakehouse/checkpoints/binance_trades_realtime_v2",
    )
    parser.add_argument("--starting-offsets", choices=["earliest", "latest"], default="earliest")
    parser.add_argument("--trigger-seconds", type=int, default=5)
    parser.add_argument("--max-offsets-per-trigger", type=int, default=0)
    parser.add_argument(
        "--once",
        action="store_true",
        help="Process currently available Kafka data and exit (validation mode).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    if args.trigger_seconds < 1 or args.max_offsets_per_trigger < 0:
        raise ValueError("Trigger seconds must be positive and max offsets non-negative")

    spark = (
        SparkSession.builder.appName("BinancePhase6KafkaToDeltaBronze")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print("=" * 72)
        print("PHASE 6 — KAFKA TO DELTA BRONZE STREAMING")
        print(f"Kafka: {args.kafka_bootstrap_servers}")
        print(f"Topic: {args.topic}")
        print(f"Delta: {args.delta_path}")
        print(f"Checkpoint: {args.checkpoint_path}")
        print(f"Starting offsets (first run only): {args.starting_offsets}")
        print("Mode:", "available-now" if args.once else "continuous")
        print("=" * 72)

        kafka_options = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.kafka_bootstrap_servers)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .option("failOnDataLoss", "true")
        )
        if args.max_offsets_per_trigger:
            kafka_options = kafka_options.option(
                "maxOffsetsPerTrigger", args.max_offsets_per_trigger
            )

        kafka_stream = kafka_options.load()
        raw = kafka_stream.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_message"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )

        parsed = raw.withColumn(
            "event", F.from_json(F.col("raw_message"), TRADE_SCHEMA)
        )
        expanded = parsed.select(
            "kafka_key",
            "raw_message",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            F.col("event.schema_version").alias("schema_version"),
            F.col("event.source").alias("source"),
            F.col("event.event_type").alias("event_type"),
            F.col("event.symbol").alias("symbol"),
            F.col("event.trade_id").alias("trade_id"),
            F.col("event.event_time_ms").alias("event_time_ms"),
            F.col("event.trade_time_ms").alias("trade_time_ms"),
            F.col("event.price").alias("price"),
            F.col("event.quantity").alias("quantity"),
            F.col("event.quote_quantity").alias("quote_quantity"),
            F.col("event.buyer_maker").alias("buyer_maker"),
            F.col("event.stream").alias("stream"),
            F.col("event.received_at_utc").alias("received_at_utc"),
            F.col("event").isNull().alias("parse_failed"),
        )

        valid = (
            F.col("schema_version").isNotNull()
            & (F.col("event_type") == "trade")
            & F.col("symbol").isin("BTCUSDT", "ETHUSDT")
            & F.col("trade_id").isNotNull()
            & F.col("event_time_ms").isNotNull()
            & F.col("trade_time_ms").isNotNull()
            & F.col("price").rlike(r"^[0-9]+(\.[0-9]+)?$")
            & F.col("quantity").rlike(r"^[0-9]+(\.[0-9]+)?$")
            & (F.expr("try_cast(price AS DECIMAL(38, 18))") > F.lit(0))
            & (F.expr("try_cast(quantity AS DECIMAL(38, 18))") > F.lit(0))
            & F.col("buyer_maker").isNotNull()
        )

        bronze = (
            expanded.withColumn("is_valid_trade", valid.cast("boolean"))
            .withColumn(
                "parse_status",
                F.when(F.col("parse_failed"), F.lit("INVALID_JSON_OR_SCHEMA"))
                .when(valid, F.lit("VALID"))
                .otherwise(F.lit("INVALID_TRADE_FIELDS")),
            )
            .drop("parse_failed")
            .withColumn(
                "trade_timestamp_utc",
                F.when(
                    F.col("trade_time_ms").isNotNull(),
                    F.timestamp_millis(F.col("trade_time_ms")),
                ),
            )
            .withColumn("ingested_at_utc", F.current_timestamp())
        )

        writer = (
            bronze.writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", args.checkpoint_path)
        )
        if args.once:
            query = writer.trigger(availableNow=True).start(args.delta_path)
        else:
            query = writer.trigger(
                processingTime=f"{args.trigger_seconds} seconds"
            ).start(args.delta_path)

        print("BRONZE_STREAM_STARTED")
        query.awaitTermination()
        print("PHASE6_KAFKA_TO_DELTA_BRONZE_COMPLETED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
