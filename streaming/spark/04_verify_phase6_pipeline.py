#!/usr/bin/env python3
"""Verify every persisted Phase 6 layer and the live ML scoring output."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from streaming.common.trade_event import LIVE_SOURCES
from streaming.common.phase6_contract import ML_FEATURES


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bronze-path", required=True)
    parser.add_argument("--silver-path", required=True)
    parser.add_argument("--gold-candles-path", required=True)
    parser.add_argument("--gold-scores-path", required=True)
    parser.add_argument("--gold-alerts-path", required=True)
    parser.add_argument("--kafka-bootstrap-servers")
    parser.add_argument("--alert-topic", default="binance.anomalies.realtime.v1")
    parser.add_argument(
        "--recovery-file",
        help="Optional fresh Binance REST JSONL used to compare recent live candles against official klines.",
    )
    return parser.parse_args()


def read_delta(spark: SparkSession, path: str, label: str):
    if not DeltaTable.isDeltaTable(spark, path):
        raise RuntimeError(f"{label} Delta table does not exist: {path}")
    # The stream may keep writing: every count must describe the same table version.
    version = DeltaTable.forPath(spark, path).history(1).first()["version"]
    return spark.read.format("delta").option("versionAsOf", version).load(path)


def duplicates(df, keys: list[str]) -> int:
    return df.groupBy(*keys).count().filter(F.col("count") > 1).count()


def main() -> None:
    args = parse_args()
    spark = (SparkSession.builder
        .appName("VerifyBinancePhase6CompletePipeline")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        bronze = read_delta(spark, args.bronze_path, "Bronze")
        silver = read_delta(spark, args.silver_path, "Silver")
        candles = read_delta(spark, args.gold_candles_path, "Gold candles")
        scores = read_delta(spark, args.gold_scores_path, "Gold scores")

        bronze_required = {"symbol", "trade_id", "is_valid_trade", "parse_status", "kafka_topic", "kafka_partition", "kafka_offset"}
        silver_required = {"symbol", "trade_id", "trade_timestamp_utc", "price_decimal", "quantity_decimal",
                           "quote_quantity_decimal", "taker_side", "is_valid_trade", "source"}
        candle_required = {"symbol", "open_time", "open", "high", "low", "close", "base_volume", "quote_volume",
                           "trade_count", "taker_buy_ratio", "vwap", "data_origin"}
        score_required = {
            "symbol", "open_time", "iforest_score", "iforest_alert",
            "kmeans_distance_score", "kmeans_alert", "rule_score", "rule_alert",
            "anomaly_alert", "alert_sources", "alert_severity", "alert_id", "data_origin", "model_version", *ML_FEATURES,
        }
        for label, df, required in [
            ("Bronze", bronze, bronze_required),
            ("Silver", silver, silver_required),
            ("Gold candles", candles, candle_required),
            ("Gold scores", scores, score_required),
        ]:
            missing = sorted(required - set(df.columns))
            if missing:
                raise RuntimeError(f"{label} missing required columns: {missing}")

        bronze_total = bronze.count()
        bronze_valid = bronze.filter(F.col("is_valid_trade") == True).count()  # noqa: E712
        silver_total = silver.count()
        candle_total = candles.count()
        score_total = scores.count()
        alert_total = 0
        if DeltaTable.isDeltaTable(spark, args.gold_alerts_path):
            alerts = spark.read.format("delta").load(args.gold_alerts_path)
            alert_total = alerts.count()
        else:
            alerts = None

        # Bronze is an immutable raw audit layer: replayed raw events may appear
        # more than once. Deduplication is enforced in the Silver layer.
        silver_dupes = duplicates(silver, ["symbol", "trade_id"])
        candle_dupes = duplicates(candles, ["symbol", "open_time"])
        score_dupes = duplicates(scores, ["symbol", "open_time"])

        print("=" * 72)
        print("PHASE 6 — END-TO-END STREAMING VERIFICATION")
        print("=" * 72)
        print(f"Bronze rows:       {bronze_total:,} (valid={bronze_valid:,})")
        print(f"Bronze rejected:   {bronze_total - bronze_valid:,}")
        quarantine_path = args.gold_candles_path.rstrip("/") + "_quarantine"
        if DeltaTable.isDeltaTable(spark, quarantine_path):
            print("Quarantined candle counts:")
            spark.read.format("delta").load(quarantine_path).groupBy("symbol", "quarantine_reason").count().show()
        print(f"Silver rows:       {silver_total:,}")
        print(f"Gold 1m candles:   {candle_total:,}")
        print(f"Gold scored rows:  {score_total:,}")
        print(f"Gold alert rows:   {alert_total:,}")
        print("Rows by symbol:")
        for label, df in [("Bronze", bronze.filter(F.col("is_valid_trade") == True)), ("Silver", silver), ("Gold candles", candles), ("Gold scores", scores)]:  # noqa: E712
            print(f"  {label}")
            df.groupBy("symbol").count().orderBy("symbol").show(truncate=False)
        print("Duplicate-key audit:")
        print("  Bronze: raw append-only audit (duplicates retained by design)")
        print(f"  Silver (symbol, trade_id):       {silver_dupes}")
        print(f"  Gold candles (symbol, open_time): {candle_dupes}")
        print(f"  Gold scores (symbol, open_time):  {score_dupes}")

        if min(bronze_total, bronze_valid, silver_total, candle_total, score_total) <= 0:
            raise RuntimeError(
                "A required layer is empty. If Gold scores are empty, keep the live stream running "
                "until each symbol has at least 62 consecutive valid one-minute candles."
            )
        if max(silver_dupes, candle_dupes, score_dupes) > 0:
            raise RuntimeError("Duplicate keys detected in one or more Phase 6 tables.")

        score_symbols = {row["symbol"] for row in scores.select("symbol").distinct().collect()}
        if score_symbols != {"BTCUSDT", "ETHUSDT"}:
            raise RuntimeError(f"Expected scored rows for both BTCUSDT and ETHUSDT; found {sorted(score_symbols)}")

        source_names = {"live_stream": LIVE_SOURCES, "historical_replay": ("binance_vision_trade_replay",)}
        origins = {r.data_origin for r in scores.select("data_origin").distinct().collect()}
        if len(origins) != 1 or not origins.issubset(source_names):
            raise RuntimeError(f"Expected one isolated live or replay origin, got {origins}")
        source = source_names[next(iter(origins))]
        valid = (F.col("source").isin(*source) & F.col("is_valid_trade")
                 & (F.col("price_decimal") > 0) & (F.col("quantity_decimal") > 0)
                 & (F.col("quote_quantity_decimal") > 0) & F.col("trade_timestamp_utc").isNotNull())
        if silver.filter(~F.coalesce(valid, F.lit(False))).limit(1).count():
            raise RuntimeError("Silver contains a rejected, incomplete or mislabelled trade.")
        keys = ["symbol", "open_time", "data_origin"]
        if scores.select(*keys).join(candles.select(*keys), keys, "left_anti").limit(1).count():
            raise RuntimeError("Scored minutes are missing their source candle or provenance.")
        valid_score = (F.col("anomaly_alert") == ((F.col("iforest_alert") == 1)
                        | (F.col("kmeans_alert") == 1) | (F.col("rule_alert") == 1)))
        for feature in [*ML_FEATURES, "iforest_score", "kmeans_distance_score"]:
            # Scores without a model_version predate the 21-variable models.
            valid_score = valid_score & (F.col("model_version").isNull() | (F.abs(F.col(feature)) < F.lit(float("inf"))))
        if scores.filter(~F.coalesce(valid_score, F.lit(False))).limit(1).count():
            raise RuntimeError("Non-finite model input/score or inconsistent detector flag.")
        # Compare IDs to the scored union even when there are no persisted
        # alerts. A missing alert table must never mask a lost threshold hit.
        alert_keys = [*keys, "alert_id"]
        expected = scores.filter("anomaly_alert").select(*alert_keys)
        if (expected.count() != alert_total or (alerts is not None and
                expected.exceptAll(alerts.select(*alert_keys)).limit(1).count())):
            raise RuntimeError("Delta alert IDs do not match the exact union of detector hits.")

        if args.recovery_file:
            recovery_path = Path(args.recovery_file)
            if not recovery_path.is_file():
                raise RuntimeError(f"Official Binance recovery file is missing: {recovery_path}")
            recovery_schema = StructType([
                StructField("symbol", StringType(), False),
                StructField("open_time", StringType(), False),
                StructField("open", DoubleType(), True),
                StructField("high", DoubleType(), True),
                StructField("low", DoubleType(), True),
                StructField("close", DoubleType(), True),
                StructField("base_volume", DoubleType(), True),
                StructField("quote_volume", DoubleType(), True),
                StructField("trade_count", LongType(), True),
                StructField("taker_buy_base_asset_volume", DoubleType(), True),
                StructField("taker_buy_ratio", DoubleType(), True),
            ])
            recovery = (spark.read.schema(recovery_schema).option("mode", "FAILFAST")
                        .json(str(recovery_path))
                        .withColumn("open_time", F.col("open_time").cast("timestamp")))
            if recovery.filter(F.col("symbol").isNull() | ~F.col("symbol").isin("BTCUSDT", "ETHUSDT")
                               | F.col("open_time").isNull()).limit(1).count():
                raise RuntimeError("Official recovery file contains an invalid symbol or timestamp.")
            if duplicates(recovery, ["symbol", "open_time"]):
                raise RuntimeError("Official recovery file contains duplicate symbol/minute keys.")

            compare_fields = [
                "open", "high", "low", "close", "base_volume", "quote_volume",
                "trade_count", "taker_buy_base_asset_volume", "taker_buy_ratio",
            ]
            recovery_bounds = recovery.agg(
                F.min("open_time").alias("begin"), F.max("open_time").alias("end")
            ).first()
            live = (candles.filter(
                        (F.col("data_origin") == "live_stream")
                        & F.col("open_time").between(recovery_bounds.begin, recovery_bounds.end)
                    )
                    .select("symbol", "open_time",
                            *[F.col(name).alias(f"live_{name}") for name in compare_fields]))
            official = recovery.select("symbol", "open_time",
                                       *[F.col(name).alias(f"official_{name}") for name in compare_fields])
            live_counts = {r.symbol: int(r["count"]) for r in live.groupBy("symbol").count().collect()}
            matched = live.join(official, ["symbol", "open_time"], "inner").cache()
            matched_counts = {r.symbol: int(r["count"]) for r in matched.groupBy("symbol").count().collect()}
            if (set(live_counts) != {"BTCUSDT", "ETHUSDT"}
                    or set(matched_counts) != {"BTCUSDT", "ETHUSDT"}
                    or any(live_counts[s] <= 0 or matched_counts.get(s, 0) != live_counts[s]
                           for s in ("BTCUSDT", "ETHUSDT"))):
                matched.unpersist()
                raise RuntimeError(
                    "Not every persisted live Gold candle in the official recovery window has a matching "
                    "Binance REST candle for both markets. Keep the real stream running longer, then verify again."
                )
            mismatch = None
            for field in compare_fields:
                actual = F.col(f"live_{field}")
                expected_value = F.col(f"official_{field}")
                if field == "trade_count":
                    different = ((actual.isNull() != expected_value.isNull())
                                 | (actual.isNotNull() & expected_value.isNotNull()
                                    & (actual != expected_value)))
                else:
                    abs_tolerance = 1e-8 if field == "quote_volume" else 1e-10
                    tolerance = F.greatest(F.abs(expected_value) * F.lit(1e-10), F.lit(abs_tolerance))
                    different = ((actual.isNull() != expected_value.isNull())
                                 | (actual.isNotNull() & expected_value.isNotNull()
                                    & (F.abs(actual - expected_value) > tolerance)))
                mismatch = different if mismatch is None else (mismatch | different)
            mismatch_count = matched.filter(F.coalesce(mismatch, F.lit(False))).count()
            print(f"Official Binance REST candle matches: {matched_counts}")
            if mismatch_count:
                matched.unpersist()
                raise RuntimeError(
                    f"{mismatch_count} live Gold candle(s) differ from official Binance REST klines. "
                    "Inspect trade-coverage quarantine and the recovery audit before accepting Phase 6."
                )
            print("Official Binance REST candle parity: PASS (OHLCV, trade count, taker-buy volume/ratio).")
            matched.unpersist()

        if args.kafka_bootstrap_servers:
            messages = (spark.read.format("kafka")
                .option("kafka.bootstrap.servers", args.kafka_bootstrap_servers)
                .option("subscribe", args.alert_topic)
                .option("startingOffsets", "earliest")
                .option("endingOffsets", "latest")
                .load()
                .select(F.col("key").cast("string").alias("kafka_key"),
                        F.get_json_object(F.col("value").cast("string"), "$.alert_id").alias("alert_id")))
            if messages.filter(F.col("kafka_key").isNull() | F.col("alert_id").isNull()
                               | (F.col("alert_id") != F.col("kafka_key"))).limit(1).count():
                raise RuntimeError("Kafka contains an invalid alert key or payload.")
            if alerts is not None and alert_total > 0:
                published = messages.select("alert_id").dropDuplicates()
                missing = alerts.select("alert_id").dropDuplicates().join(published, "alert_id", "left_anti").count()
                if missing:
                    raise RuntimeError(f"{missing} Delta alert IDs were not found in the retained Kafka topic.")
                print(f"Kafka transport: {alerts.select('alert_id').distinct().count():,} Delta alert IDs matched.")
            else:
                print("Kafka topic readable; no Delta alerts crossed the thresholds, so alert delivery was not exercised.")
        else:
            print("Kafka alert delivery was not checked; supply --kafka-bootstrap-servers to check it.")

        print("PHASE6_BRONZE_SILVER_GOLD_ML_VERIFICATION_PASSED")
        print("Note: alert_total may be zero when no market minute crosses an alert threshold.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
