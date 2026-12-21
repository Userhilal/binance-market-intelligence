#!/usr/bin/env python3
"""One bounded RF experiment, fixed before its independent period was read.

Single change from the delivered model: the fit keeps every >=1% move of the
training period instead of one row in five. Negatives stay sampled at one in
five and carry weight five, so the class prior is preserved. Features, trees,
depth, seed, target, cut dates and threshold rule are unchanged.

The delivered test period was already consulted: it is reported for comparison
only. The decision uses December 2026, never used for any fit or setting.
Metric: scikit-learn average precision (step-wise), NOT Spark areaUnderPR used by
train.py; the two are never compared. Reports written on 2026-12-20 stored it
under the key "pr_auc" (see docs/experiments/METRICS.md).
Decision rule: recommend the candidate only if its December average precision beats both
the delivered model and the volatility baseline, with the lower bound of the
paired day-bootstrap 95% interval above zero in both cases.

Never run beside the streaming driver. Existing artefacts are never replaced.
"""
import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel
from sklearn.metrics import average_precision_score, roc_auc_score

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from machine_learning.forecast.contract import RETURN_TARGET, RETURN_THRESHOLD, TARGETS, classification_metrics
from machine_learning.forecast.train import select_threshold
from machine_learning.forecast.volatility import FEATURES, add_features, valid_features

TRAIN_CUT, VALIDATION_CUT = "2026-08-14 12:00:00", "2026-10-07 06:00:00"
INDEPENDENT_START = "2026-12-01 00:00:00"
DIVISOR = 5


def labelled(frame):
    return (valid_features(add_features(frame, labels=True)).filter(F.col("future_rv_5m").isNotNull())
            .withColumn("label", (F.col("future_abs_return_5m") >= RETURN_THRESHOLD).cast("double"))
            .select("symbol", "open_time", "target_end_time", "label", *FEATURES))


def probability(model, frame, name):
    return (model.transform(frame).withColumn(name, vector_to_array("probability")[1])
            .drop("features", "rawPrediction", "probability", "prediction"))


def describe(label, score, threshold):
    hit = score >= threshold
    counts = dict(rows=len(label), positives=int(label.sum()), tp=int((hit & label).sum()),
                  fp=int((hit & ~label).sum()), fn=int((~hit & label).sum()))
    return classification_metrics(counts) | dict(threshold=threshold, average_precision=float(average_precision_score(label, score)),
                                                 roc_auc=float(roc_auc_score(label, score)))


def compare(rows, thresholds, seed=42, rounds=1000):
    data = rows.toPandas()
    label = data["label"].to_numpy() == 1
    out = {name: describe(label, data[name].to_numpy(), cut) for name, cut in thresholds.items()}
    for name in ("delivered", "candidate"):
        out[name]["brier"] = float(np.mean((data[name] - label) ** 2))
    out["by_symbol_average_precision"] = {s: {n: float(average_precision_score(label[k], data[n].to_numpy()[k])) for n in thresholds}
                               for s in sorted(data["symbol"].unique()) for k in [(data["symbol"] == s).to_numpy()]}
    # Moves cluster in time: resample whole days, not minutes.
    days = data["open_time"].dt.floor("D").to_numpy()
    groups = [np.flatnonzero(days == d) for d in np.unique(days)]
    rng, gaps = np.random.default_rng(seed), {"delivered": [], "baseline": []}
    for _ in range(rounds):
        pick = np.concatenate([groups[i] for i in rng.integers(len(groups), size=len(groups))])
        if label[pick].any():
            best = average_precision_score(label[pick], data["candidate"].to_numpy()[pick])
            for other in gaps:
                gaps[other].append(best - average_precision_score(label[pick], data[other].to_numpy()[pick]))
    out["candidate_average_precision_gain_ci95"] = {k: [float(x) for x in np.quantile(v, [0.025, 0.975])] for k, v in gaps.items()}
    out["days"] = len(groups)
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--history-path", required=True)
    p.add_argument("--independent-jsonl", required=True)
    p.add_argument("--delivered-model", required=True)
    p.add_argument("--delivered-metrics", type=Path, required=True)
    p.add_argument("--candidate-model", required=True)
    p.add_argument("--report", type=Path, required=True)
    args = p.parse_args()
    if Path(args.candidate_model).exists() or args.report.exists():
        p.error("Candidate or report already exists: preserved, nothing was run")
    delivered = json.loads(args.delivered_metrics.read_text(encoding="utf-8"))
    if delivered["features"] != FEATURES or delivered["target_kind"] != RETURN_TARGET:
        raise ValueError("Delivered report does not describe this feature order and target")
    spark = SparkSession.builder.appName("BoundedRfExperiment").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    started = time.monotonic()
    try:
        model = PipelineModel.load(args.delivered_model)
        if model.uid != delivered["model_uid"]:
            raise ValueError("Delivered model and report identities differ")
        history = spark.read.format("delta").option("versionAsOf", delivered["historical_source"]["delta_version"]).load(args.history_path)
        a, b, c = (F.to_timestamp(F.lit(x)) for x in (TRAIN_CUT, VALIDATION_CUT, INDEPENDENT_START))
        rows = labelled(history).persist(StorageLevel.DISK_ONLY)
        train = rows.filter(F.col("target_end_time") < a)
        kept = F.pmod(F.xxhash64("symbol", "open_time"), F.lit(DIVISOR)) == 0
        fit = (train.filter((F.col("label") == 1) | kept)
               .withColumn("weight", F.when(F.col("label") == 1, 1.0).otherwise(float(DIVISOR)))
               .select("label", "weight", *FEATURES).persist(StorageLevel.MEMORY_AND_DISK))
        size = fit.agg(F.count("*").alias("rows"), F.sum("label").alias("positives")).first()
        print("EXPERIMENT_FIT", size.rows, int(size.positives), flush=True)
        tick = time.monotonic()
        candidate = Pipeline(stages=[VectorAssembler(inputCols=FEATURES, outputCol="features"),
            RandomForestClassifier(numTrees=40, maxDepth=7, maxBins=32, seed=42, weightCol="weight")]).fit(fit)
        fit_seconds = time.monotonic() - tick
        fit.unpersist()
        validation = rows.filter((F.col("open_time") >= a) & (F.col("target_end_time") < b))
        cut, f1 = select_threshold(probability(candidate, validation, "probability_high_volatility"), RETURN_TARGET)
        candidate.write().save(args.candidate_model)
        print("CANDIDATE_FROZEN", candidate.uid, "threshold", cut, flush=True)
        # Only now is the independent period read.
        base = {s: v["past_rv_p90"] for s, v in delivered["thresholds_training_only"].items()}
        scale = F.create_map(*[x for s, v in base.items() for x in (F.lit(s), F.lit(v))])
        december = (spark.read.json(args.independent_jsonl).withColumn("open_time", F.to_timestamp("open_time")))
        independent = labelled(december).filter(F.col("open_time") >= c)
        thresholds = dict(delivered=delivered["prediction_threshold_selected_on_validation"], candidate=cut, baseline=1.0)
        def scored(frame):
            both = probability(candidate, probability(model, frame, "delivered"), "candidate")
            return both.withColumn("baseline", F.col("past_rv_5m") / scale[F.col("symbol")]).select(
                "symbol", "open_time", "label", *thresholds)
        tick = time.monotonic()
        result = compare(scored(independent), thresholds)
        score_seconds = time.monotonic() - tick
        seen = compare(scored(rows.filter(F.col("open_time") >= b)), thresholds)
        gain = result["candidate_average_precision_gain_ci95"]
        accepted = min(gain["delivered"][0], gain["baseline"][0]) > 0
        bounds = independent.agg(F.min("open_time"), F.max("open_time")).first()
        report = dict(generated_at=datetime.now(timezone.utc).isoformat(), protocol=__doc__, target=TARGETS[RETURN_TARGET],
            delivered_uid=model.uid, candidate_uid=candidate.uid, features=FEATURES, fit_rows=size.rows,
            fit_positives=int(size.positives), delivered_fit_positives=delivered.get("fit_positives"),
            candidate_validation_f1=f1, independent_bounds_utc=[str(x) for x in bounds],
            independent_period=result, already_consulted_test=seen,
            seconds=dict(fit=round(fit_seconds, 1), score_independent=round(score_seconds, 1), total=round(time.monotonic() - started, 1)),
            probabilities_calibrated=False, candidate_recommended=accepted)
        args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report, indent=1))
        print("BOUNDED_RF_EXPERIMENT_COMPLETED", "recommended" if accepted else "delivered model kept")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
