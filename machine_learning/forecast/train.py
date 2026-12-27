#!/usr/bin/env python3
"""Train Spark MLlib RF on the 21 real historical variables; audit validation and test.

The input is the Gold feature table written by 01_build_market_features.py. This
branch reads no output of the anomaly detectors.
"""
import argparse
import json
import sys
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F
from pyspark.storagelevel import StorageLevel

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from machine_learning.forecast.volatility import FEATURES, HORIZON, add_clock, add_labels, valid_features
from machine_learning.forecast.contract import (
    DEFAULT_TARGET, RETURN_TARGET, RETURN_THRESHOLD, TARGETS, classification_metrics, classify_target,
)


def evaluate(frame, score, threshold):
    predicted = F.col(score) >= F.lit(threshold)
    actual = F.col("label") == F.lit(1.0)
    counts = frame.agg(F.count("*").alias("rows"), F.sum(actual.cast("long")).alias("positives"),
        F.sum((actual & predicted).cast("long")).alias("tp"), F.sum((~actual & predicted).cast("long")).alias("fp"),
        F.sum((actual & ~predicted).cast("long")).alias("fn")).first().asDict()
    return classification_metrics(counts) | {
        "pr_auc": BinaryClassificationEvaluator(labelCol="label", rawPredictionCol=score, metricName="areaUnderPR", numBins=0).evaluate(frame),
        "roc_auc": BinaryClassificationEvaluator(labelCol="label", rawPredictionCol=score, metricName="areaUnderROC", numBins=0).evaluate(frame),
    }


def select_threshold(frame):
    """Best F1 on validation, among observed score quantiles (positives are rare)."""
    levels = [0.5, 0.75, 0.9, 0.95, 0.975, 0.98, 0.985, 0.99, 0.9925, 0.995, 0.9965, 0.9975, 0.998, 0.9985, 0.999, 0.9995]
    score = "probability_high_volatility"
    grid = sorted(set(frame.agg(F.percentile(score, F.array(*map(F.lit, levels)))).first()[0]))
    actual = F.col("label") == F.lit(1.0)
    expressions = [F.sum(actual.cast("long")).alias("positives")]
    for i, t in enumerate(grid):
        pred = F.col(score) >= t
        expressions.extend([F.sum((actual & pred).cast("long")).alias(f"tp{i}"),
                            F.sum(pred.cast("long")).alias(f"pred{i}")])
    r = frame.agg(*expressions).first()

    def f1(i):
        total = r["positives"] + r[f"pred{i}"]
        return 2 * r[f"tp{i}"] / total if total else 0
    best = max(range(len(grid)), key=lambda i: (f1(i), grid[i]))
    return grid[best], f1(best)


# Compared on the validation split only. "natural" keeps the real frequency of
# large moves; "balanced" gives both classes the same total weight.
CANDIDATES = [dict(weights="natural", maxDepth=7), dict(weights="balanced", maxDepth=7),
              dict(weights="balanced", maxDepth=10)]


def fit(train, weights, maxDepth, negative_weight):
    totals = train.agg(F.sum("label").alias("positives"), F.count("*").alias("rows")).first()
    negatives = (totals["rows"] - totals["positives"]) * negative_weight
    positive_weight = negatives / totals["positives"] if weights == "balanced" else 1.0
    weighted = train.withColumn("weight", F.when(F.col("label") == 1.0, F.lit(float(positive_weight)))
                                .otherwise(F.lit(float(negative_weight))))
    return Pipeline(stages=[
        VectorAssembler(inputCols=FEATURES, outputCol="features"),
        RandomForestClassifier(numTrees=40, maxDepth=maxDepth, maxBins=32, seed=42, weightCol="weight",
                               minInstancesPerNode=20)]).fit(weighted)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--features-path", required=True)
    p.add_argument("--model-path", required=True)
    p.add_argument("--predictions-path", required=True)
    p.add_argument("--report", type=Path, required=True)
    p.add_argument("--train-cut", default="2026-08-14 12:00:00")
    p.add_argument("--validation-cut", default="2026-10-07 06:00:00")
    p.add_argument("--training-sample-divisor", type=int, default=5)
    p.add_argument("--target", choices=tuple(TARGETS), default=RETURN_TARGET)
    args=p.parse_args()
    if args.training_sample_divisor < 1:
        p.error("training-sample-divisor must be positive")
    if len({Path(x).resolve() for x in (args.features_path, args.predictions_path, args.model_path)}) != 3:
        p.error("Specify separate paths for features, model and holdout.")
    spark=(SparkSession.builder.appName("BinanceSparkRandomForestVolatility")
        .config("spark.sql.session.timeZone","UTC")
        .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions","8").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        source_version=int(DeltaTable.forPath(spark,args.features_path).history(1).select("version").first()["version"])
        history=spark.read.format("delta").option("versionAsOf",source_version).load(args.features_path)
        rows=(valid_features(add_labels(add_clock(history))).filter(F.col("future_rv_5m").isNotNull())
              .select("symbol","open_time","decision_time","target_end_time","outcome_due_at","close",
                      "future_rv_5m","future_abs_return_5m","past_rv_5m",*FEATURES))
        a,b=(F.to_timestamp(F.lit(value)) for value in (args.train_cut,args.validation_cut))
        work=(rows.withColumn("split", F.when(F.col("target_end_time")<a,"train")
               .when((F.col("open_time")>=a)&(F.col("target_end_time")<b),"validation")
               .when(F.col("open_time")>=b,"test"))
              .filter(F.col("split").isNotNull()).persist(StorageLevel.DISK_ONLY))
        size={row.split:row["count"] for row in work.groupBy("split").count().collect()}
        if set(size)!={"train","validation","test"}:
            raise ValueError(f"Incomplete chronological split: {size}")
        thresholds=(work.filter(F.col("split")=="train").groupBy("symbol")
                    .agg(F.percentile_approx("future_rv_5m",0.90,10000).alias("label_threshold"),
                         F.percentile_approx("past_rv_5m",0.90,10000).alias("baseline_threshold")))
        key = "future_rv_p90"
        if args.target == RETURN_TARGET:
            thresholds = thresholds.withColumn("label_threshold", F.lit(RETURN_THRESHOLD))
            key = "fixed_abs_return_5m"
        thresholds_out={r.symbol:{key:r.label_threshold,"past_rv_p90":r.baseline_threshold}
                        for r in thresholds.collect()}
        if set(thresholds_out)!={"BTCUSDT","ETHUSDT"} or min(v["past_rv_p90"] for v in thresholds_out.values())<=0:
            raise ValueError("Required positive training thresholds not available for both symbols.")
        positive = classify_target(args.target, F.col("future_rv_5m"), F.col("future_abs_return_5m"),
                                   F.col("label_threshold"))
        data=(work.join(F.broadcast(thresholds),"symbol")
              .withColumn("label", positive.cast("double"))
              .withColumn("baseline_score",F.col("past_rv_5m")/F.col("baseline_threshold")))
        label_counts=[r.asDict() for r in data.groupBy("symbol","split").agg(F.count("*").alias("rows"),
            F.sum("label").alias("positives")).orderBy("symbol","split").collect()]
        print("LABEL_COUNTS_BEFORE_FIT",json.dumps(label_counts),flush=True)
        # Large moves are rare: keep every positive minute and a reproducible part
        # of the others, whose weight restores their real share.
        divisor=args.training_sample_divisor
        fitted=(data.filter(F.col("split")=="train")
            .filter((F.col("label")==1.0)|(F.pmod(F.xxhash64("symbol","open_time"),F.lit(divisor))==0))
            .select("label",*FEATURES).persist(StorageLevel.MEMORY_AND_DISK))
        fit_count=fitted.count()
        if fit_count < 1_000 or fitted.select("label").distinct().count()!=2:
            raise ValueError("Insufficient real labeled training rows.")

        def predict(candidate, split):
            return (candidate.transform(data.filter(F.col("split")==split))
                    .withColumn("probability_high_volatility",vector_to_array("probability")[1])
                    .drop("features","probability","prediction","rawPrediction")
                    .persist(StorageLevel.DISK_ONLY))
        trials=[]
        for options in CANDIDATES:
            candidate=fit(fitted,negative_weight=divisor,**options)
            scored=predict(candidate,"validation")
            cut,f1=select_threshold(scored)
            quality=evaluate(scored,"probability_high_volatility",cut)
            scored.unpersist()
            trials.append((quality["pr_auc"],f1,cut,options,candidate))
            print("CANDIDATE",json.dumps(options|{"validation_pr_auc":quality["pr_auc"],"validation_f1":f1}),flush=True)
        fitted.unpersist()
        _,validation_f1,threshold,chosen,model=max(trials,key=lambda t:t[0])
        # The test split is read once, by the model already chosen.
        evaluated=predict(model,"test")
        test=evaluated.filter(F.col("split")=="test")
        rf=evaluate(test,"probability_high_volatility",threshold)
        baseline=evaluate(test,"baseline_score",1.0)
        brier=test.agg(F.avg(F.pow(F.col("probability_high_volatility")-F.col("label"),2))).first()[0]
        report={"horizon_minutes":HORIZON,"target":TARGETS[args.target],"target_kind":args.target,
            "model_uid":model.uid,"auc_num_bins":0,
            "target_end_time_note":"Last target candle open time; its observation is final one minute later.",
            "cut_times_utc":{"train_end":args.train_cut,"validation_end":args.validation_cut},
            "split_rows":size,"label_counts_by_symbol_split":label_counts,
            "historical_source":{"path":args.features_path,"delta_version":source_version},"fit_rows":fit_count,"negative_sampling_divisor":divisor,
            "candidates_on_validation":[o|{"validation_pr_auc":q,"validation_f1":f} for q,f,_,o,_ in trials],
            "selected_candidate":chosen,"classifier":"Spark MLlib RandomForestClassifier",
            "thresholds_training_only":thresholds_out,"prediction_threshold_selected_on_validation":threshold,
            "validation_f1_at_selected_threshold":validation_f1,"test_random_forest":rf|{"brier":brier},
            "test_recent_volatility_baseline":baseline,"probabilities_calibrated":False,"features":FEATURES}
        (test.withColumn("predict_high_volatility",F.col("probability_high_volatility")>=threshold)
             .withColumn("target_kind",F.lit(args.target))
             .withColumn("outcome_observed_at",F.col("outcome_due_at"))
             .withColumn("data_origin",F.lit("historical_holdout"))
             .write.format("delta").mode("overwrite").option("overwriteSchema","true").save(args.predictions_path))
        model.write().overwrite().save(args.model_path)
        args.report.parent.mkdir(parents=True,exist_ok=True)
        args.report.write_text(json.dumps(report,indent=2)+"\n",encoding="utf-8")
        print(json.dumps(report,indent=2))
        print("BINANCE_VOLATILITY_MODEL_EVALUATED_ON_HOLDOUT")
        evaluated.unpersist()
        work.unpersist()
    finally:
        spark.stop()

if __name__=="__main__":
    main()
