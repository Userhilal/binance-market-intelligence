"""Measure what each of the 21 variables brings to the saved risk model.

Two real measures: its importance inside the saved Random Forest, and its ability
to rank the test minutes on its own (ROC-AUC, 0.5 = no information). Nothing is
trained or modified.
"""
import argparse
import csv
import json
import sys
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from machine_learning.features.contract import FEATURES  # noqa: E402

LAKE = "/home/jovyan/lakehouse"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model-path", default=f"{LAKE}/models/volatility-rf-return-1pct-v2")
    parser.add_argument("--holdout-path", default=f"{LAKE}/gold/binance_volatility_holdout_return-1pct-v2")
    parser.add_argument("--output", type=Path, default=ROOT / "docs/risk_variable_relevance.csv")
    args = parser.parse_args()
    from sklearn.metrics import roc_auc_score
    spark = SparkSession.builder.appName("BinanceVariableRelevance").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        model = PipelineModel.load(args.model_path)
        if list(model.stages[0].getInputCols()) != FEATURES:
            raise SystemExit("The saved model does not use the 21-variable contract")
        importance = model.stages[-1].featureImportances.toArray()
        test = spark.read.format("delta").load(args.holdout_path).select("label", *FEATURES)
        rows = test.count()
        columns = {name: [r[0] for r in test.select(name).collect()] for name in ("label", *FEATURES)}
        label = columns["label"]
        table = []
        for name, weight in zip(FEATURES, importance):
            auc = roc_auc_score(label, columns[name])
            table.append(dict(variable=name, importance=round(float(weight), 5),
                              test_auc_alone=round(max(auc, 1 - auc), 4), direction="+" if auc >= 0.5 else "-"))
        table.sort(key=lambda r: -r["importance"])
        with args.output.open("w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=list(table[0]))
            writer.writeheader()
            writer.writerows(table)
        print(json.dumps(dict(model_uid=model.uid, rows=rows, positives=int(sum(label)), table=table), indent=1))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
