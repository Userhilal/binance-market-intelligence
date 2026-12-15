"""Read-only check of the live feature and model contract on actual historical candles."""
from __future__ import annotations

import json
import math
import sys
from collections import Counter
from importlib import import_module
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from machine_learning.common.anomaly_policy import rule_signals
from streaming.common.phase6_contract import BASE_FEATURES, ML_FEATURES, transform_model_row

pipeline = import_module("streaming.spark.03_run_phase6_pipeline")


def main():
    config = pipeline._load_project_config(str(ROOT / "config/anomaly_detection.json"))
    bundles = pipeline._load_models(str(ROOT / "models/anomaly_detection"), config["symbols"])
    feature_audit = json.loads((ROOT / "docs/feature_engineering/feature_audit.json").read_text(encoding="utf-8"))
    raw_features = feature_audit["feature_columns"]
    if set(raw_features) != set(BASE_FEATURES) | {"hour_utc", "simple_return_1m", "return_zscore_5m", "return_zscore_15m"}:
        raise ValueError("Historical feature list differs from the 21-feature contract")

    spark = (SparkSession.builder.appName("BinancePhase6RuntimeIntegrationTest")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        source = spark.read.format("delta").load(config["feature_delta_path"])
        first = F.lit(feature_audit["first_timestamp"]).cast("timestamp")
        interval_minutes = 180
        sample = source.filter((F.col("open_time") >= first)
                               & (F.col("open_time") < first + F.expr(f"INTERVAL {interval_minutes} MINUTES")))
        keys = ["symbol", "open_time"]
        # Reconstruct from candle fields alone. Never pass stored features to the scorer.
        candles = sample.select(*keys, "close", "base_volume", "trade_count", "taker_buy_base_asset_volume")
        actual = pipeline._compute_features(candles, candles.select(*keys), config)
        reference = sample.select(*keys, *raw_features).collect()
        expected = {(r.symbol, r.open_time): r for r in reference
                    if all(r[c] is not None and math.isfinite(r[c]) for c in BASE_FEATURES)}
        rows = actual.collect()
        if len(rows) != len(expected) or set(expected) != {(r.symbol, r.open_time) for r in rows}:
            raise ValueError(f"Key or warm-up mismatch: {len(expected)} expected and {len(rows)} actual")
        counts = Counter(row.symbol for row in rows)
        if counts != {s: interval_minutes - 61 for s in config["symbols"]}:
            raise ValueError(f"Expected 61 warm-up minutes per market, got usable counts {counts}")
        max_diff = dict.fromkeys(raw_features + ML_FEATURES, 0.0)
        for row in rows:
            ref = expected[row.symbol, row.open_time]
            targets = {name: ref[name] for name in raw_features}
            targets.update(zip(ML_FEATURES, transform_model_row(ref), strict=True))
            for name, target in targets.items():
                value = row[name]
                if target is None and value is None:
                    continue
                if target is None or value is None or not math.isclose(value, target, abs_tol=1e-10, rel_tol=1e-8):
                    raise ValueError(f"{row.symbol} {row.open_time} {name}: {target} expected, got {value}")
                max_diff[name] = max(max_diff[name], abs(value - target))
            expected_flags = rule_signals(
                ref.return_zscore_60m, ref.volume_zscore_15m, ref.volume_zscore_60m,
                ref.trades_zscore_15m, ref.trades_zscore_60m,
                config["rule_zscore_threshold"], config["extreme_price_zscore_threshold"])
            if expected_flags != (row.rule_price_signal, row.rule_volume_signal, row.rule_activity_signal, row.rule_alert):
                raise ValueError(f"Rule mismatch for {row.symbol} at {row.open_time}")

        for symbol, bundle in bundles.items():
            scored = list(pipeline._score_batch([r for r in rows if r.symbol == symbol], bundle, []))
            if len(scored) != counts[symbol] or not all(math.isfinite(x) for r in scored for x in r):
                raise ValueError(f"Invalid detector scores for {symbol}")
        print(json.dumps({"historical_sample_start_utc": feature_audit["first_timestamp"],
                          "minutes_per_symbol": interval_minutes, "scored_per_symbol": counts,
                          "max_absolute_difference": max_diff}, indent=2))
        print("PHASE6_RUNTIME_INTEGRATION_PASSED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
