#!/usr/bin/env python3
"""Fail-closed Phase 7 acceptance for the real Binance Lambda convergence."""
from __future__ import annotations

import argparse
import importlib
import json
import math
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F

FIELDS = {
    "open": "double",
    "high": "double",
    "low": "double",
    "close": "double",
    "base_volume": "double",
    "quote_volume": "double",
    "trade_count": "long",
    "taker_buy_base_asset_volume": "double",
    "taker_buy_ratio": "double",
}
KEYS = ["symbol", "open_time"]
SYMBOLS = ("BTCUSDT", "ETHUSDT")
ALLOWED_ORIGINS = ("historical_exchange", "live_stream", "exchange_backfill")


def delta_version(spark, path: str) -> int:
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, path):
        raise ValueError(f"Not a Delta table or table missing: {path}")
    return int(DeltaTable.forPath(spark, path).history(1).select("version").first()["version"])


def row_counts(frame, group_cols):
    return {
        tuple(str(row[c]) for c in group_cols): int(row["count"])
        for row in frame.groupBy(*group_cols).count().collect()
    }


def compare_frames(expected, actual, fields):
    left = expected.select(*KEYS, "data_origin", *fields).alias("e")
    right = actual.select(*KEYS, "data_origin", *fields).alias("a")
    joined = left.join(right, KEYS, "full_outer")
    expected_missing = joined.filter(F.col("e.data_origin").isNull()).count()
    actual_missing = joined.filter(F.col("a.data_origin").isNull()).count()

    mismatch = F.col("e.data_origin") != F.col("a.data_origin")
    for name in fields:
        lcol, rcol = F.col(f"e.{name}"), F.col(f"a.{name}")
        null_diff = lcol.isNull() != rcol.isNull()
        if name == "trade_count":
            field_diff = lcol != rcol
        else:
            abs_tol = 1e-8 if name == "quote_volume" else 1e-10
            tolerance = F.greatest(F.lit(abs_tol), F.abs(lcol) * F.lit(1e-10))
            field_diff = F.abs(lcol - rcol) > tolerance
        mismatch = mismatch | null_diff | (F.coalesce(field_diff, F.lit(False)))

    mismatched_rows = joined.filter(
        F.col("e.data_origin").isNotNull()
        & F.col("a.data_origin").isNotNull()
        & F.coalesce(mismatch, F.lit(True))
    ).count()
    return expected_missing, actual_missing, mismatched_rows


def compare_features(spark, recent_source, unified, feature_names):
    """Compare identical causal feature calculations on the recent source branch and unified Gold."""
    from machine_learning.forecast.volatility import add_features, valid_features

    recent_order = Window.partitionBy("symbol").orderBy(F.col("open_time").desc())
    sample_keys = (recent_source.withColumn("_rn", F.row_number().over(recent_order))
                   .filter(F.col("_rn") <= 1000).select(*KEYS))

    recent_features = valid_features(add_features(recent_source)).join(sample_keys, KEYS, "inner")
    unified_features = valid_features(add_features(unified)).join(sample_keys, KEYS, "inner")
    left = recent_features.select(*KEYS, *feature_names).alias("l")
    right = unified_features.select(*KEYS, *feature_names).alias("r")
    joined = left.join(right, KEYS, "full_outer")
    left_only = joined.filter(F.col(f"l.{feature_names[0]}").isNull()).count()
    right_only = joined.filter(F.col(f"r.{feature_names[0]}").isNull()).count()
    diff = F.lit(False)
    for name in feature_names:
        lcol, rcol = F.col(f"l.{name}"), F.col(f"r.{name}")
        diff = diff | (F.abs(lcol - rcol) > F.greatest(F.lit(1e-12), F.abs(lcol) * F.lit(1e-10)))
    mismatches = joined.filter(
        F.col(f"l.{feature_names[0]}").isNotNull()
        & F.col(f"r.{feature_names[0]}").isNotNull()
        & F.coalesce(diff, F.lit(True))
    ).count()
    counts = row_counts(recent_features, ["symbol"])
    per_symbol = {symbol: counts.get((symbol,), 0) for symbol in SYMBOLS}
    return {
        "feature_count": len(feature_names),
        "feature_names": list(feature_names),
        "compared_rows_per_symbol": per_symbol,
        "recent_only_rows": int(left_only),
        "unified_only_rows": int(right_only),
        "mismatched_rows": int(mismatches),
    }


def verify_exchange_parity(path: Path):
    if not path.is_file():
        raise ValueError(f"Missing real-trade vs official Binance candle parity evidence: {path}")
    data = json.loads(path.read_text(encoding="utf-8"))
    matched = data.get("matched", {})
    if any(int(matched.get(symbol, 0)) < 60 for symbol in SYMBOLS):
        raise ValueError("Official Binance candle parity requires at least 60 matched minutes per symbol.")
    if data.get("mismatches"):
        raise ValueError(f"Official Binance candle parity contains mismatches: {data['mismatches']}")
    origins = data.get("data_origins", [])
    if not any(origin in origins for origin in ("historical_replay", "live_stream")):
        raise ValueError("Parity evidence is not linked to real trade-derived candles.")
    return {
        "status": "PASS",
        "date_utc": data.get("date_utc"),
        "matched_per_symbol": {s: int(matched[s]) for s in SYMBOLS},
        "max_absolute_difference": data.get("max_absolute_difference", {}),
        "data_origins": origins,
        "provenance_note": "Archived real-trade replay; not represented as a continuous live test.",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--historical-path", required=True)
    parser.add_argument("--stream-path", required=True)
    parser.add_argument("--unified-path", required=True)
    parser.add_argument("--recovery-file", type=Path, required=True)
    parser.add_argument("--audit-json", type=Path, required=True)
    parser.add_argument("--exchange-parity-json", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()

    if len({args.historical_path.rstrip("/"), args.stream_path.rstrip("/"), args.unified_path.rstrip("/")}) != 3:
        parser.error("Historical, streaming and unified Delta paths must be distinct.")
    if not args.recovery_file.is_file():
        raise FileNotFoundError(f"Official Binance recovery file missing: {args.recovery_file}")
    if not args.audit_json.is_file():
        raise FileNotFoundError(f"Convergence audit missing: {args.audit_json}")

    spark = (SparkSession.builder.appName("BinancePhase7FinalAcceptance")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    try:
        publisher = importlib.import_module("analytics.lakehouse.04_publish_unified_candles")
        audit = json.loads(args.audit_json.read_text(encoding="utf-8"))
        # Pin the exact source snapshots published by the convergence job. The live
        # Structured Streaming writer may commit a newer version while this verifier runs.
        historical_version = int(audit.get("historical_delta_version", -1))
        stream_version = int(audit.get("stream_delta_version", -1))
        if historical_version < 0 or stream_version < 0:
            raise ValueError("Convergence audit is missing the source Delta snapshot versions.")
        unified_version = delta_version(spark, args.unified_path)

        historical_raw = spark.read.format("delta").option("versionAsOf", historical_version).load(args.historical_path)
        stream_raw = spark.read.format("delta").option("versionAsOf", stream_version).load(args.stream_path)
        historical = publisher.canonical(historical_raw, "historical_exchange")
        stream = publisher.canonical(stream_raw).filter(F.col("data_origin") == "live_stream")
        publisher.ensure_valid(historical, "Historical Delta")
        publisher.ensure_valid(stream, "Live streaming Delta")

        keys = list(KEYS)
        stream_recovered, recovery_summary = publisher.with_recovery(
            spark, args.recovery_file, stream, keys
        )
        recovery_counts = recovery_summary.get("rows", {})
        if set(recovery_counts) != set(SYMBOLS) or any(int(recovery_counts.get(s, 0)) < 62 for s in SYMBOLS):
            raise ValueError(f"Official recovery does not provide at least 62 real closed minutes per symbol: {recovery_counts}")

        # Rebuild the exact deterministic winner set used by the Phase 7 publisher.
        candidates = historical.unionByName(stream_recovered)
        priority = (F.when(F.col("data_origin") == "historical_exchange", 1)
                    .when(F.col("data_origin") == "live_stream", 2)
                    .when(F.col("data_origin") == "exchange_backfill", 3).otherwise(4))
        listing = Window.partitionBy(*keys)
        expected = (candidates.withColumn("source_candidates", F.count("*").over(listing))
                    .withColumn("_rank", F.row_number().over(listing.orderBy(priority)))
                    .filter(F.col("_rank") == 1).drop("_rank"))

        actual = spark.read.format("delta").load(args.unified_path)
        publisher.ensure_valid(actual, "Unified Gold")
        duplicate_keys = actual.groupBy(*keys).count().filter(F.col("count") > 1).count()
        if duplicate_keys:
            raise ValueError(f"Unified Gold contains {duplicate_keys} duplicate symbol/minute keys.")

        origins = {row["data_origin"] for row in actual.select("data_origin").distinct().collect()}
        if not origins.issubset(set(ALLOWED_ORIGINS)) or "historical_replay" in origins:
            raise ValueError(f"Unexpected or replay provenance in production unified Gold: {sorted(origins)}")

        symbols = {row["symbol"] for row in actual.select("symbol").distinct().collect()}
        if symbols != set(SYMBOLS):
            raise ValueError(f"Unified Gold must contain both BTCUSDT and ETHUSDT, got {sorted(symbols)}")

        future = actual.filter(F.col("close_time_exclusive") > F.current_timestamp()).count()
        if future:
            raise ValueError(f"Unified Gold contains {future} open or future candles.")

        expected_missing, actual_missing, value_mismatches = compare_frames(expected, actual, list(FIELDS))
        if expected_missing or actual_missing or value_mismatches:
            raise ValueError(
                "Unified Gold differs from the deterministic source union: "
                f"expected_missing={expected_missing}, actual_missing={actual_missing}, "
                f"value_mismatches={value_mismatches}"
            )

        actual_counts = row_counts(actual, ["symbol", "data_origin"])
        source_counts = {
            symbol: {origin: actual_counts.get((symbol, origin), 0) for origin in ALLOWED_ORIGINS}
            for symbol in SYMBOLS
        }
        if any(source_counts[s]["historical_exchange"] < 500_000 for s in SYMBOLS):
            raise ValueError(f"Expected the full historical batch in unified Gold: {source_counts}")
        if any(source_counts[s]["live_stream"] < 1 for s in SYMBOLS):
            raise ValueError(f"Real live-stream candles are missing for one or both symbols: {source_counts}")
        if any(source_counts[s]["exchange_backfill"] < 1 for s in SYMBOLS):
            raise ValueError(f"Official REST backfill is missing for one or both symbols: {source_counts}")

        timeline = Window.partitionBy("symbol").orderBy("open_time")
        gap_rows = (actual.withColumn("_previous", F.lag("open_time").over(timeline))
                    .withColumn("_missing", F.greatest(F.lit(0),
                        ((F.col("open_time").cast("long") - F.col("_previous").cast("long")) / 60 - 1).cast("long")))
                    .groupBy("symbol").agg(F.sum("_missing").alias("missing_minutes")))
        gaps = {row.symbol: int(row.missing_minutes or 0) for row in gap_rows.collect()}

        if audit.get("replay_enabled") is not False:
            raise ValueError("The production convergence audit must explicitly exclude replay data.")
        if audit.get("missing_minutes_preserved") != gaps:
            raise ValueError(
                f"Gap audit mismatch: stored={audit.get('missing_minutes_preserved')}, recomputed={gaps}"
            )
        audit_sources = {
            (str(x.get("symbol")), str(x.get("data_origin"))): int(x.get("count", 0))
            for x in audit.get("sources", [])
        }
        for symbol in SYMBOLS:
            for origin in ALLOWED_ORIGINS:
                if audit_sources.get((symbol, origin), 0) != source_counts[symbol][origin]:
                    raise ValueError(f"Source-lineage audit mismatch for {symbol}/{origin}.")
        audit_overlaps = int(audit.get("overlapping_keys_resolved", -1))
        expected_overlaps = expected.filter(F.col("source_candidates") > 1).count()
        if audit_overlaps != expected_overlaps:
            raise ValueError(f"Overlap audit mismatch: stored={audit_overlaps}, recomputed={expected_overlaps}")

        # Verify the shared causal 10-feature forecast contract independently on the recent
        # stream+official-backfill branch and on the final unified table.
        from machine_learning.forecast.volatility import FEATURES
        recent_priority = (F.when(F.col("data_origin") == "live_stream", 1)
                           .when(F.col("data_origin") == "exchange_backfill", 2).otherwise(3))
        recent_ranked = (stream_recovered.withColumn("_rank", F.row_number().over(listing.orderBy(recent_priority)))
                         .filter(F.col("_rank") == 1).drop("_rank"))
        recovery_raw = publisher.read_recovery(spark, args.recovery_file)
        recovery_bounds = (recovery_raw.groupBy("symbol")
                           .agg(F.min("open_time").alias("_start"), F.max("open_time").alias("_end")))
        recent_source = (recent_ranked.join(recovery_bounds, "symbol")
                         .filter(F.col("open_time").between(F.col("_start"), F.col("_end")))
                         .drop("_start", "_end"))
        unified_recent = (actual.join(recovery_bounds, "symbol")
                          .filter(F.col("open_time").between(F.col("_start"), F.col("_end")))
                          .drop("_start", "_end"))
        recent_gap_rows = (recent_source.withColumn("_previous", F.lag("open_time").over(timeline))
                           .withColumn("_missing", F.greatest(F.lit(0),
                               ((F.col("open_time").cast("long") - F.col("_previous").cast("long")) / 60 - 1).cast("long")))
                           .groupBy("symbol").agg(F.sum("_missing").alias("missing_minutes")))
        recent_gaps = {row.symbol: int(row.missing_minutes or 0) for row in recent_gap_rows.collect()}
        if any(recent_gaps.get(s, -1) != 0 for s in SYMBOLS):
            raise ValueError(f"The official recent recovery interval is not fully contiguous: {recent_gaps}")
        feature_report = compare_features(spark, recent_source, unified_recent, FEATURES)
        if any(feature_report["compared_rows_per_symbol"].get(s, 0) < 900 for s in SYMBOLS):
            raise ValueError(f"Insufficient contiguous recent feature rows for parity: {feature_report}")
        if feature_report["recent_only_rows"] or feature_report["unified_only_rows"] or feature_report["mismatched_rows"]:
            raise ValueError(f"Causal feature parity failed: {feature_report}")

        parity_report = verify_exchange_parity(args.exchange_parity_json)
        total_rows = actual.count()
        report = {
            "status": "PASS",
            "phase": "7",
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "scope": "historical batch + real Binance live stream + official Binance REST backfill",
            "delta_versions": {
                "historical": historical_version,
                "stream": stream_version,
                "unified": unified_version,
            },
            "rows": {
                "unified_total": total_rows,
                "source_counts_by_symbol": source_counts,
            },
            "integrity": {
                "duplicate_keys": int(duplicate_keys),
                "expected_rows_missing": int(expected_missing),
                "unexpected_rows": int(actual_missing),
                "field_or_provenance_mismatches": int(value_mismatches),
                "production_replay_rows": 0,
                "source_union_exact": True,
                "deterministic_precedence": "historical_exchange > matching live_stream > exchange_backfill; conflicting live rows replaced by official REST candles",
            },
            "overlap": {
                "resolved_keys": expected_overlaps,
                "official_recovery_overlap_keys": int(recovery_summary.get("overlap", 0)),
                "official_recovery_disagreements_replaced": int(recovery_summary.get("disagreements", 0)),
            },
            "missing_minutes_preserved": gaps,
            "recovery_rows_by_symbol": {s: int(recovery_counts[s]) for s in SYMBOLS},
            "causal_feature_parity": feature_report,
            "official_exchange_candle_parity": parity_report,
            "limitations": [
                "Archived trade-replay parity is explicitly labeled as replay, not continuous live validation.",
                "A single local Kafka broker is not a high-availability production deployment.",
                "This phase validates data convergence; it does not train or alter Phase 5/8 models.",
            ],
        }
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report, indent=2))
        print("PHASE7_LAMBDA_CONVERGENCE_ACCEPTANCE_PASSED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
