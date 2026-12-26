#!/usr/bin/env python3
"""Materialize one auditable Gold minute snapshot from verified batch and stream Delta."""
import argparse
import json
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.storagelevel import StorageLevel
from functools import reduce
from operator import or_

FIELDS = {
    "open": "double", "high": "double", "low": "double", "close": "double",
    "base_volume": "double", "quote_volume": "double", "trade_count": "long",
    "taker_buy_base_asset_volume": "double", "taker_buy_ratio": "double",
}
SYMBOLS = ["BTCUSDT", "ETHUSDT"]


def canonical(frame, source=None):
    origin = F.lit(source) if source else F.col("data_origin")
    return (frame.select("symbol", F.col("open_time").cast("timestamp").alias("open_time"),
                         *(F.col(c).cast(t).alias(c) for c, t in FIELDS.items()),
                         origin.alias("data_origin"))
            .withColumn("close_time_exclusive", F.col("open_time") + F.expr("INTERVAL 1 MINUTE"))
            .withColumn("vwap", F.when(F.col("base_volume") > 0, F.col("quote_volume") / F.col("base_volume"))))


def ensure_valid(frame, label):
    invalid = (
        ~F.col("symbol").isin(SYMBOLS) | F.col("symbol").isNull() | F.col("open_time").isNull()
        | (F.date_trunc("minute", "open_time") != F.col("open_time"))
        | (F.col("high") < F.greatest("open", "close", "low"))
        | (F.col("low") > F.least("open", "close", "high")) | (F.col("low") <= 0)
        | (F.col("open") <= 0) | (F.col("close") <= 0)
        | (F.col("base_volume") < 0) | (F.col("quote_volume") < 0) | (F.col("trade_count") < 0)
        | (F.col("taker_buy_base_asset_volume") < 0)
        | (F.col("taker_buy_base_asset_volume") > F.col("base_volume") + F.lit(1e-9))
        | ((F.col("base_volume") > 0) & (F.col("taker_buy_ratio").isNull()
            | (F.col("taker_buy_ratio") < 0) | (F.col("taker_buy_ratio") > F.lit(1.0 + 1e-10))))
    )
    for name, dtype in FIELDS.items():
        if name != "taker_buy_ratio":
            invalid = invalid | F.col(name).isNull()
        if dtype == "double":
            invalid = invalid | F.isnan(name) | F.col(name).isin(float("inf"), float("-inf"))
    if frame.filter(invalid).limit(1).count():
        raise ValueError(f"{label} contains invalid canonical candles; no snapshot was published.")
    if frame.groupBy("symbol", "open_time").count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError(f"{label} contains duplicate symbol/minute keys; no snapshot was published.")


def with_recovery(spark, path, stream, keys):
    schema = "symbol string, open_time timestamp, " + ", ".join(f"{k} {v}" for k, v in FIELDS.items())
    recovered = canonical(spark.read.schema(schema).option("mode", "FAILFAST").json(str(path)),
                          "exchange_backfill").persist()
    ensure_valid(recovered, "Exchange API")
    if recovered.where(F.col("close_time_exclusive") > F.current_timestamp()).count():
        raise ValueError("Exchange recovery file contains an open or future minute.")
    counts = {r.symbol: r["count"] for r in recovered.groupBy("symbol").count().collect()}
    if set(counts) != set(SYMBOLS):
        raise ValueError("Expected a closed recovery interval for both markets")
    # A partial live minute can pass every OHLC check. Retain the original V3
    # record for diagnosis but prefer the official close on a discrepancy.
    overlap = stream.alias("s").join(recovered.alias("r"), keys)
    def differs(name):
        left, right = F.col(f"s.{name}"), F.col(f"r.{name}")
        tolerance = 0 if name == "trade_count" else F.greatest(
            F.lit(1e-8 if name == "quote_volume" else 1e-10), F.abs(right) * 1e-10)
        return (left.isNull() != right.isNull()) | (F.abs(left - right) > tolerance)
    conflicts = overlap.filter(reduce(or_, map(differs, FIELDS))).select(*keys).persist()
    summary = {"rows": counts, "overlap": overlap.count(), "disagreements": conflicts.count(),
               "first_examples": [r.asDict() for r in conflicts.orderBy(*keys).limit(10)
                                  .select("symbol", F.col("open_time").cast("string")).collect()]}
    # Keep a matching live observation in preference to a REST copy.
    return stream.join(conflicts, keys, "left_anti").unionByName(recovered), summary


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--historical-path", required=True)
    p.add_argument("--stream-path", required=True)
    p.add_argument("--output-path", required=True)
    p.add_argument("--audit-json", type=Path)
    p.add_argument("--recovery-file", type=Path, help="Closed exchange minutes from recover_minutes.py")
    p.add_argument("--include-replay", action="store_true", help="Include replay only in a separate audit snapshot")
    args = p.parse_args()
    normalized_paths = [value.rstrip("/") for value in (args.historical_path, args.stream_path, args.output_path)]
    if len(set(normalized_paths)) != 3:
        p.error("Output must be a dedicated Delta table distinct from either upstream source.")
    spark = (SparkSession.builder.appName("BinanceUnifiedGoldCandles")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        versioned = []
        from delta.tables import DeltaTable
        for path in (args.historical_path, args.stream_path):
            version = DeltaTable.forPath(spark, path).history(1).select("version").first()["version"]
            versioned.append((version, spark.read.format("delta").option("versionAsOf", version).load(path)))
        (historical_version, historical), (stream_version, streaming) = versioned
        accepted = ["live_stream"] + (["historical_replay"] if args.include_replay else [])
        history_df = canonical(historical, "historical_exchange")
        stream_df = canonical(streaming).filter(F.col("data_origin").isin(accepted))
        ensure_valid(history_df, "Historical Delta")
        ensure_valid(stream_df, "Streaming Delta")
        keys = ["symbol", "open_time"]
        recovery = None
        if args.recovery_file:
            stream_df, recovery = with_recovery(spark, args.recovery_file, stream_df, keys)
        candidates = history_df.unionByName(stream_df)
        priority = (F.when(F.col("data_origin") == "historical_exchange", 1)
                    .when(F.col("data_origin") == "live_stream", 2)
                    .when(F.col("data_origin") == "exchange_backfill", 3).otherwise(4))
        listing = Window.partitionBy(*keys)
        ranked = (candidates.withColumn("source_candidates", F.count("*").over(listing))
                  .withColumn("_rank", F.row_number().over(listing.orderBy(priority))))
        unified = ranked.filter(F.col("_rank") == 1).drop("_rank").persist(StorageLevel.DISK_ONLY)
        if unified.limit(1).count() == 0:
            raise ValueError("No actual historical or accepted streaming candles; no table was written.")
        if not args.include_replay and unified.filter(F.col("data_origin") == "historical_replay").limit(1).count():
            raise AssertionError("Replay data cannot appear in a production snapshot.")
        by_source = [row.asDict() for row in unified.groupBy("symbol", "data_origin").count().collect()]
        overlaps = unified.filter(F.col("source_candidates") > 1).count()
        timeline = Window.partitionBy("symbol").orderBy("open_time")
        missing = (unified.withColumn("_previous", F.lag("open_time").over(timeline))
            .withColumn("missing_minutes", F.greatest(F.lit(0),
                ((F.col("open_time").cast("long") - F.col("_previous").cast("long")) / 60 - 1).cast("long")))
            .groupBy("symbol").agg(F.sum("missing_minutes").alias("missing_minutes")))
        gaps = {row.symbol: row.missing_minutes for row in missing.collect()}
        unified.write.format("delta").mode("overwrite").save(args.output_path)
        report = {"sources": by_source, "overlapping_keys_resolved": overlaps, "missing_minutes_preserved": gaps,
                  "historical_delta_version": historical_version, "stream_delta_version": stream_version,
                  "replay_enabled": args.include_replay, "recovery": recovery}
        if args.audit_json:
            args.audit_json.parent.mkdir(parents=True, exist_ok=True)
            args.audit_json.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report, indent=2))
        print("BINANCE_UNIFIED_GOLD_SNAPSHOT_WRITTEN")
        unified.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
