#!/usr/bin/env python3
"""Save the training distribution of the 21 variables and model scores for drift monitoring.

Variables and anomaly scores come from the TRAIN split. The risk probability
comes from the held-out TEST split, because a forest is overconfident on the
minutes it was fitted on.
"""
import argparse
import json
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from machine_learning.features.contract import FEATURES

LAKE = "/home/jovyan/lakehouse/gold"


def distribution(frame, names):
    """Ten equal-frequency intervals per market, with their exact observed shares."""
    levels = F.array(*(F.lit(i / 10) for i in range(1, 10)))
    result = {}
    for row in frame.groupBy("symbol").agg(
            *(F.percentile_approx(n, levels, 10_000).alias(n) for n in names)).collect():
        edges = {n: sorted(set(map(float, row[n]))) for n in names}
        counts = [F.count("*").alias("_rows")]
        for n in names:
            counts += [F.count_if(F.col(n) >= edge).alias(f"{n}__{i}") for i, edge in enumerate(edges[n])]
        seen = frame.filter(F.col("symbol") == row["symbol"]).agg(*counts).first()
        result[row["symbol"]] = {}
        for n in names:
            at_least = [seen["_rows"], *(seen[f"{n}__{i}"] for i in range(len(edges[n]))), 0]
            result[row["symbol"]][n] = {
                "edges": edges[n], "shares": [(a - b) / seen["_rows"] for a, b in zip(at_least, at_least[1:])]}
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--scored", default=f"{LAKE}/anomaly_detection/scored")
    p.add_argument("--holdout", default=f"{LAKE}/binance_risk_holdout")
    p.add_argument("--metrics", type=Path, required=True)
    p.add_argument("--thresholds", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    args = p.parse_args()
    spark = SparkSession.builder.appName("BinanceDriftReference").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        train = spark.read.format("delta").load(args.scored).filter(F.col("split") == "train")
        reference = distribution(train, [*FEATURES, "iforest_score", "kmeans_distance_score"])
        risk = distribution(spark.read.format("delta").load(args.holdout), ["probability_high_volatility"])
        for symbol, values in risk.items():
            reference[symbol].update(values)
        output = {"method": "PSI over training deciles",
                  "model_uid": json.loads(args.metrics.read_text(encoding="utf-8"))["model_uid"],
                  "model_versions": {r["symbol"]: r["model_version"]
                                     for r in json.loads(args.thresholds.read_text(encoding="utf-8"))},
                  "symbols": reference}
        args.output.write_text(json.dumps(output, indent=1) + "\n", encoding="utf-8")
        print("BINANCE_DRIFT_REFERENCE_WRITTEN", {s: len(v) for s, v in reference.items()})
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
