#!/usr/bin/env python3
"""Inspect and validate the Phase 6 Delta Bronze output."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--delta-path",
        default="/home/jovyan/lakehouse/bronze/binance_trades_realtime_v2",
    )
    parser.add_argument("--show-rows", type=int, default=10)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = (
        SparkSession.builder.appName("VerifyBinancePhase6BronzeDelta")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        df = spark.read.format("delta").load(args.delta_path)
        required = {
            "symbol", "trade_id", "price", "quantity", "trade_time_ms",
            "kafka_topic", "kafka_partition", "kafka_offset", "is_valid_trade",
            "parse_status", "ingested_at_utc",
        }
        missing = sorted(required - set(df.columns))
        if missing:
            raise RuntimeError(f"Bronze Delta is missing columns: {missing}")

        total = df.count()
        print(f"Bronze Delta path: {args.delta_path}")
        print(f"Total rows: {total:,}")
        print("Rows by symbol and validation status:")
        (
            df.groupBy("symbol", "is_valid_trade", "parse_status")
            .count()
            .orderBy("symbol", "parse_status")
            .show(truncate=False)
        )
        print("Latest ingested records:")
        (
            df.orderBy(F.col("ingested_at_utc").desc())
            .select(
                "symbol", "trade_id", "price", "quantity", "quote_quantity",
                "trade_timestamp_utc", "kafka_partition", "kafka_offset",
                "is_valid_trade", "ingested_at_utc",
            )
            .show(args.show_rows, truncate=False)
        )

        valid_count = df.filter(F.col("is_valid_trade") == True).count()  # noqa: E712
        print(f"Valid trade rows: {valid_count:,}")
        if total == 0:
            raise RuntimeError("Bronze Delta exists but contains no rows")
        if valid_count == 0:
            raise RuntimeError("Bronze Delta contains no valid trade rows")
        print("PHASE6_BRONZE_DELTA_VERIFICATION_PASSED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
