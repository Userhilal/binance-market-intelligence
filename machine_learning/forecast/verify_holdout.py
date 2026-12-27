"""Rebuild the held-out inputs and outcomes, then replay the saved Spark model."""
import argparse
import json
import math
import sys
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from machine_learning.forecast.contract import (
    DEFAULT_TARGET, HORIZON, RETURN_TARGET, RETURN_THRESHOLD, TARGETS,
    classification_metrics, classify_target,
)
from machine_learning.forecast.train import evaluate
from machine_learning.forecast.volatility import FEATURES, add_features, valid_features

LAKE = "/home/jovyan/lakehouse"
KEYS = ["symbol", "open_time"]
PROB = "probability_high_volatility"


def check(ok, message):
    if not ok:
        raise ValueError(message)


def verify_cuts(history, meta):
    """Compute expected split sizes from the actual uninterrupted study calendar."""
    a, b = (datetime.fromisoformat(meta["cut_times_utc"][k]) for k in ("train_end", "validation_end"))
    ranges = history.groupBy("symbol").agg(
        F.min("open_time").alias("first"), F.max("open_time").alias("last"),
        F.count("*").alias("total"), F.countDistinct("open_time").alias("unique_times"),
        F.sum((F.date_trunc("minute", "open_time") != F.col("open_time")).cast("long")).alias("unaligned"),
    ).collect()
    check({r.symbol for r in ranges} == {"BTCUSDT", "ETHUSDT"}, "Unexpected symbols")
    expected = dict(train=0, validation=0, test=0)
    minute = timedelta(minutes=1)
    for row in ranges:
        end = row.last + minute
        check(row.first < a < b < end, "Invalid chronological cuts")
        check(row.total == row.unique_times == (end - row.first) // minute and row.unaligned == 0,
              f"{row.symbol}: historical candles have duplicates, gaps or invalid minute boundaries")
        expected["train"] += (a - row.first) // minute - 61 - HORIZON
        expected["validation"] += (b - a) // minute - HORIZON
        expected["test"] += (end - b) // minute - HORIZON
    check(expected == meta["split_rows"], f"Purged split counts differ: {expected}")
    return b


def compare_metrics(measured, saved, legacy_bins):
    expected = saved | classification_metrics(saved)
    # The archived evaluator binned scores by partition. Report the signed
    # difference against the full curve separately from exact decision checks.
    differences = {}
    for key, value in measured.items():
        reference = saved.get(key, expected[key])
        if legacy_bins and key in ("pr_auc", "roc_auc"):
            check(0 <= reference <= 1, f"Invalid archived {key}")
            differences[key] = value - reference
            continue
        same = (value is reference if value is None or reference is None
                else math.isclose(value, reference, rel_tol=0, abs_tol=1e-10))
        check(same, f"{key}: expected {reference}, got {value}")
    return differences


def replay(spark, args, meta):
    """Rebuild the test period from the feature table and score it with the saved model."""
    kind = meta.get("target_kind", DEFAULT_TARGET)
    check(kind in TARGETS and meta["horizon_minutes"] == HORIZON and meta["features"] == FEATURES,
          "Unsupported saved forecast contract")
    threshold = meta["prediction_threshold_selected_on_validation"]
    check(0 < threshold < 1, "Invalid prediction threshold")
    model = PipelineModel.load(args.model_path)
    check(meta.get("model_uid") == model.uid and list(model.stages[0].getInputCols()) == FEATURES,
          "Model and metrics do not agree")
    history = spark.read.format("delta").load(args.historical_path).select(
        *KEYS, "close", "base_volume", "trade_count", "taker_buy_base_asset_volume")
    cut = verify_cuts(history, meta)
    source = history.filter(F.col("open_time") >= F.lit(cut - timedelta(minutes=61)))
    inputs = (valid_features(add_features(source, labels=True))
              .where((F.col("open_time") >= F.lit(cut)) & F.col("future_rv_5m").isNotNull()))
    limits = []
    for symbol, values in meta["thresholds_training_only"].items():
        target = values["fixed_abs_return_5m" if kind == RETURN_TARGET else "future_rv_p90"]
        check(target > 0 and values["past_rv_p90"] > 0, "Invalid training threshold")
        check(kind != RETURN_TARGET or target == RETURN_THRESHOLD, "Unexpected fixed return threshold")
        limits.append((symbol, target, values["past_rv_p90"]))
    level = spark.createDataFrame(limits, "symbol string, label_threshold double, baseline_threshold double")
    label = classify_target(kind, F.col("future_rv_5m"), F.col("future_abs_return_5m"), F.col("label_threshold"))
    expected = (model.transform(inputs.join(F.broadcast(level), "symbol"))
                .withColumn(PROB, vector_to_array("probability")[1])
                .withColumn("label", label.cast("double"))
                .withColumn("baseline_score", F.col("past_rv_5m") / F.col("baseline_threshold"))
                .withColumn("predict_high_volatility", F.col(PROB) >= threshold)
                .withColumn("outcome_observed_at", F.col("outcome_due_at"))
                .withColumn("data_origin", F.lit("historical_holdout"))
                .withColumn("split", F.lit("test"))
                .withColumn("target_kind", F.lit(kind)))
    return expected, model


def verify(spark, args, meta):
    kind = meta.get("target_kind", DEFAULT_TARGET)
    threshold = meta["prediction_threshold_selected_on_validation"]
    expected, model = replay(spark, args, meta)
    stored = spark.read.format("delta").load(args.predictions_path)
    exact = ["label", "decision_time", "target_end_time", "outcome_observed_at",
             "predict_high_volatility", "data_origin", "split"]
    numeric = ["close", "future_rv_5m", "label_threshold", "baseline_score", "past_rv_5m", PROB, *FEATURES]
    # The original realized-volatility model predates these additional columns.
    if kind == RETURN_TARGET or "target_kind" in stored.columns:
        exact += ["target_kind", "outcome_due_at"]
        numeric.append("future_abs_return_5m")
    saved = stored.select(*KEYS, *(F.col(c).alias("saved_" + c) for c in exact + numeric))
    good = F.lit(True)
    for c in exact:
        good = good & F.col(c).eqNullSafe(F.col("saved_" + c))
    for c in numeric:
        good = good & (F.abs(F.col(c) - F.col("saved_" + c)) <= 1e-10)
    comparison = (expected.join(saved, KEYS, "full")
                  .select(*KEYS, "label", "baseline_score", PROB,
                          F.abs(F.col(PROB) - F.col("saved_" + PROB)).alias("error"),
                          F.coalesce(good, F.lit(False)).alias("matched"))
                  .persist(StorageLevel.DISK_ONLY))
    try:
        audit = comparison.agg(
            F.count("*").alias("rows"), F.countDistinct(*KEYS).alias("keys"),
            F.sum((~F.col("matched")).cast("long")).alias("mismatches"),
            F.max("error").alias("max_probability_error"),
            F.avg(F.pow(F.col(PROB) - F.col("label"), 2)).alias("brier"),
        ).first().asDict()
        check(audit["keys"] == audit["rows"] == meta["split_rows"]["test"] and audit["mismatches"] == 0,
              f"Holdout coverage, features, labels, times or predictions differ: {audit}")
        rf = evaluate(comparison, PROB, threshold) | {"brier": audit.pop("brier")}
        baseline = evaluate(comparison, "baseline_score", 1.0)
        legacy_bins = meta.get("auc_num_bins", 1000) != 0
        differences = {"rf": compare_metrics(rf, meta["test_random_forest"], legacy_bins),
                       "baseline": compare_metrics(baseline, meta["test_recent_volatility_baseline"], legacy_bins)}
        return dict(target_kind=kind, model_uid=model.uid, cut_times_utc=meta["cut_times_utc"],
                    split_rows=meta["split_rows"], holdout=audit, test_random_forest=rf,
                    test_recent_volatility_baseline=baseline, classification_threshold=threshold,
                    auc_num_bins=0, full_curve_minus_archived_binned_auc=differences, numeric_absolute_tolerance=1e-10)
    finally:
        comparison.unpersist()


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--predictions-path", default=f"{LAKE}/gold/binance_volatility_holdout_return-1pct-v2")
    p.add_argument("--model-path", default=f"{LAKE}/models/volatility-rf-return-1pct-v2")
    p.add_argument("--historical-path", default=f"{LAKE}/gold/market_features")
    p.add_argument("--metrics", type=Path, default=ROOT / "models/volatility_risk/metrics.json")
    p.add_argument("--report", type=Path)
    args = p.parse_args()
    if args.report and args.report.resolve() == args.metrics.resolve():
        p.error("Use a separate report file to preserve the trained metrics.")
    meta = json.loads(args.metrics.read_text(encoding="utf-8"))
    spark = (SparkSession.builder.appName("BinanceHoldoutVerification")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        result = json.dumps(verify(spark, args, meta), indent=2, allow_nan=False)
        if args.report:
            args.report.parent.mkdir(parents=True, exist_ok=True)
            args.report.write_text(result + "\n", encoding="utf-8")
        print(result)
        print("BINANCE_HOLDOUT_VERIFIED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
