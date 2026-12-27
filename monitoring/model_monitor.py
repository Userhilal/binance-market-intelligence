"""Follow live scores, drift and realized performance of both ML branches.

Every figure comes from stored live results. A measure without enough
observations is left out, never replaced by a default value.
"""
import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from machine_learning.common.drift import psi, shares
from machine_learning.common.metrics import classification_metrics
from machine_learning.features.contract import FEATURES
from machine_learning.forecast.contract import HORIZON, RETURN_TARGET, RETURN_THRESHOLD, classify_target

ROOT = Path(__file__).resolve().parents[1]
WINDOW = timedelta(hours=24)
MIN_ROWS = 100
DETECTORS = {"zscore_rule": "rule_alert", "isolation_forest": "iforest_alert", "minibatch_kmeans": "kmeans_alert"}
# The hour of day only matches its reference once the window covers a whole day.
CALENDAR = {"hour_utc", "hour_sin", "hour_cos"}


def realized(predictions, closes):
    """Pair each forecast issued in time with the closes observed at t and t+5."""
    pairs = []
    for row in predictions:
        if row["recorded_at_utc"] >= row["outcome_due_at"]:
            continue  # computed after the fact, during a catch-up: not a forecast
        window = [closes.get((row["symbol"], row["open_time"] + timedelta(minutes=i))) for i in range(HORIZON + 1)]
        if None in window:
            continue
        move = abs(window[-1] - window[0]) / window[0]
        pairs.append((row["probability_high_volatility"], bool(row["predict_high_volatility"]),
                      bool(classify_target(RETURN_TARGET, None, move, RETURN_THRESHOLD))))
    return pairs


def performance(pairs):
    if not pairs:
        return None
    counts = dict(rows=len(pairs), positives=sum(a for *_, a in pairs), tp=sum(p and a for _, p, a in pairs),
                  fp=sum(p and not a for _, p, a in pairs), fn=sum(a and not p for _, p, a in pairs))
    return classification_metrics(counts) | {"brier": float(np.mean([(s - a) ** 2 for s, _, a in pairs]))}


def compute(spark, args, now=None):
    """Return the monitoring report for the last 24 hours of live results."""
    now = now or datetime.now(timezone.utc)
    since = F.lit((now - WINDOW).strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp")
    reference = json.loads(args.reference.read_text(encoding="utf-8"))

    def recent(path, columns):
        if not DeltaTable.isDeltaTable(spark, path):
            return []
        frame = spark.read.format("delta").load(path)
        if set(columns) - set(frame.columns):
            return []
        return [r.asDict() for r in frame.filter((F.col("open_time") >= since) & (F.col("data_origin") == "live_stream"))
                .select(*columns).collect()]

    base = ["symbol", "open_time"]
    features = recent(args.features, [*base, *FEATURES])
    scores = recent(args.scores, [*base, "model_version", "iforest_score", "kmeans_distance_score", *DETECTORS.values()])
    predictions = recent(args.predictions, [*base, "outcome_due_at", "recorded_at_utc", "model_uid",
                                            "probability_high_volatility", "predict_high_volatility"])
    closes = {(r["symbol"], r["open_time"]): r["close"] for r in recent(args.candles, [*base, "close"])}
    report = {"generated_at": now.isoformat(), "window_hours": WINDOW.total_seconds() / 3600,
              "minimum_rows": MIN_ROWS, "symbols": {}}
    for symbol, known in reference["symbols"].items():
        own = {
            "features": [r for r in features if r["symbol"] == symbol],
            "scores": [r for r in scores if r["symbol"] == symbol
                       and r["model_version"] == reference["model_versions"][symbol]],
            "risk": [r for r in predictions if r["symbol"] == symbol and r["model_uid"] == reference["model_uid"]],
        }
        entry = {"rows": {name: len(rows) for name, rows in own.items()}, "psi": {}, "alert_rate": {}}
        for source, names in (("features", FEATURES), ("scores", ("iforest_score", "kmeans_distance_score")),
                              ("risk", ("probability_high_volatility",))):
            if len(own[source]) < MIN_ROWS:
                continue
            for name in names:
                if name in CALENDAR and len(own[source]) < 1400:
                    continue
                entry["psi"][name] = psi(known[name]["shares"],
                                         shares([r[name] for r in own[source]], known[name]["edges"]))
        if len(own["scores"]) >= MIN_ROWS:
            entry["alert_rate"] = {name: float(np.mean([r[column] for r in own["scores"]]))
                                   for name, column in DETECTORS.items()}
        pairs = realized(own["risk"], closes)
        entry["risk_predicted_rate"] = float(np.mean([r["predict_high_volatility"] for r in own["risk"]])) if own["risk"] else None
        entry["risk_performance"] = performance(pairs)
        report["symbols"][symbol] = entry
    report["quarantine"] = {
        name: spark.read.format("delta").load(path).count() if DeltaTable.isDeltaTable(spark, path) else 0
        for name, path in (("candles", args.candles.rstrip("/") + "_quarantine"),
                           ("trades", args.silver.rstrip("/") + "_quarantine"))}
    rejected = args.websocket_quarantine
    report["quarantine"]["websocket_messages"] = (
        sum(1 for _ in rejected.open(encoding="utf-8")) if rejected.is_file() else 0)
    return report


def flatten(report):
    """One row per measure, for the Delta history."""
    for symbol, entry in report["symbols"].items():
        groups = {"psi": entry["psi"], "alert_rate": entry["alert_rate"],
                  "rows": entry["rows"], "risk_performance": entry["risk_performance"] or {}}
        for kind, values in groups.items():
            for name, value in values.items():
                if value is not None:
                    yield symbol, kind, name, float(value)


def parse(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("--features", "--scores", "--predictions", "--candles", "--silver", "--history"):
        p.add_argument(name, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--reference", type=Path, default=ROOT / "models/monitoring_reference.json")
    p.add_argument("--websocket-quarantine", type=Path, default=ROOT / "data/bronze/quarantine/websocket.jsonl")
    return p.parse_args(argv)


def publish(spark, args):
    report = compute(spark, args)
    pending = args.output.with_suffix(".tmp")
    pending.write_text(json.dumps(report, allow_nan=False), encoding="utf-8")
    pending.replace(args.output)
    rows = list(flatten(report))
    if rows:
        (spark.createDataFrame(rows, "symbol string, kind string, name string, value double").coalesce(1)
         .withColumn("measured_at_utc", F.lit(report["generated_at"]).cast("timestamp"))
         .write.format("delta").mode("append").save(args.history))
    print("BINANCE_MODEL_MONITORING", {s: e["rows"] for s, e in report["symbols"].items()}, flush=True)
    return report
