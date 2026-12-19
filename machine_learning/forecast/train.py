#!/usr/bin/env python3
"""Train Spark MLlib RF on real historical minutes; audit validation and test."""
import argparse
import json
import sys
from datetime import datetime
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
from machine_learning.forecast.volatility import FEATURES, HORIZON, add_features, valid_features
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


def select_threshold(frame, kind):
    grid = [i/20 for i in range(1,20)]
    if kind == RETURN_TARGET:
        # Fixed one-percent moves are rare. Search small probabilities too.
        grid = [0.0005, 0.001, 0.0025, 0.005, 0.01, 0.02, 0.03, 0.04] + grid
    actual = F.col("label") == F.lit(1.0)
    expressions = [F.sum(actual.cast("long")).alias("positives")]
    for i,t in enumerate(grid):
        pred = F.col("probability_high_volatility") >= t
        expressions.extend([F.sum((actual & pred).cast("long")).alias(f"tp{i}"),
                            F.sum(pred.cast("long")).alias(f"pred{i}")])
    r = frame.agg(*expressions).first()
    def f1(i):
        return 2*r[f"tp{i}"]/(r["positives"]+r[f"pred{i}"]) if r["positives"]+r[f"pred{i}"] else 0
    best = max(range(len(grid)), key=lambda i:(f1(i), grid[i]))
    return grid[best], f1(best)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--candles-path", required=True)
    p.add_argument("--historical-only", action="store_true", help="Input is verified batch-only Delta, not unified Gold")
    p.add_argument("--model-path", required=True)
    p.add_argument("--predictions-path", required=True)
    p.add_argument("--report", type=Path, required=True)
    p.add_argument("--train-cut", default="2026-08-14 12:00:00")
    p.add_argument("--validation-cut", default="2026-10-07 06:00:00")
    p.add_argument("--overwrite-existing", action="store_true", help="Explicitly replace active model and holdout after saving a backup")
    p.add_argument("--training-sample-divisor", type=int, default=5)
    p.add_argument("--target", choices=tuple(TARGETS), default=DEFAULT_TARGET)
    args=p.parse_args()
    if args.training_sample_divisor < 1:
        p.error("training-sample-divisor must be positive")
    if len({Path(x).resolve() for x in (args.candles_path, args.predictions_path, args.model_path)}) != 3:
        p.error("Specify separate paths for candles, model and holdout.")
    if not args.overwrite_existing and any(Path(x).exists() for x in (args.model_path, args.predictions_path, args.report)):
        p.error("Existing active artifacts found. Back them up and choose separate paths or explicitly pass --overwrite-existing.")
    spark=(SparkSession.builder.appName("BinanceSparkRandomForestVolatility")
        .config("spark.sql.session.timeZone","UTC")
        .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions","8").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        source_version=int(DeltaTable.forPath(spark,args.candles_path).history(1).select("version").first()["version"])
        history=spark.read.format("delta").option("versionAsOf",source_version).load(args.candles_path)
        if "data_origin" in history.columns:
            history=history.filter(F.col("data_origin")=="historical_exchange")
        elif not args.historical_only:
            raise ValueError("Input lacks explicit historical provenance; pass --historical-only only for the verified batch table")
        rows=(valid_features(add_features(history,labels=True)).filter(F.col("future_rv_5m").isNotNull())
              .select("symbol","open_time","decision_time","target_end_time","outcome_due_at","close",
                      "future_rv_5m","future_abs_return_5m",*FEATURES))
        a,b=(F.to_timestamp(F.lit(value)) for value in (args.train_cut,args.validation_cut))
        work=(rows.withColumn("split", F.when(F.col("target_end_time")<a,"train")
               .when((F.col("open_time")>=a)&(F.col("target_end_time")<b),"validation")
               .when(F.col("open_time")>=b,"test"))
              .filter(F.col("split").isNotNull()).persist(StorageLevel.DISK_ONLY))
        size={row.split:row["count"] for row in work.groupBy("split").count().collect()}
        if set(size)!={"train","validation","test"}:
            raise ValueError(f"Incomplete chronological split: {size}")
        split_clock_rows = work.groupBy("symbol", "split").agg(
            F.min("open_time").alias("min_open_time"), F.max("open_time").alias("max_open_time"),
            F.max("outcome_due_at").alias("max_outcome_due_at")).orderBy("symbol", "split").collect()
        cut_a, cut_b = datetime.fromisoformat(args.train_cut), datetime.fromisoformat(args.validation_cut)
        split_clock_audit = []
        for clock in split_clock_rows:
            if ((clock.split == "train" and clock.max_outcome_due_at > cut_a)
                or (clock.split == "validation" and (clock.min_open_time < cut_a or clock.max_outcome_due_at > cut_b))
                or (clock.split == "test" and clock.min_open_time < cut_b)):
                raise ValueError(f"Future label horizon crosses chronological split boundary: {clock}")
            split_clock_audit.append({k: (v.isoformat() if isinstance(v, datetime) else v) for k,v in clock.asDict().items()})
        print("SPLIT_HORIZON_PURGE_VERIFIED", json.dumps(split_clock_audit), flush=True)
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
        label_counts = [r.asDict() for r in data.groupBy("symbol", "split").agg(F.count("*").alias("rows"), F.sum("label").alias("positives")).orderBy("symbol", "split").collect()]
        print("LABEL_COUNTS_BEFORE_FIT", json.dumps(label_counts), flush=True)
        fitted=(data.filter(F.col("split")=="train")
            .filter(F.pmod(F.xxhash64("symbol","open_time"),F.lit(args.training_sample_divisor))==0)
            .select("label",*FEATURES).persist(StorageLevel.MEMORY_AND_DISK))
        fit_summary=fitted.agg(F.count("*").alias("rows"), F.sum("label").alias("positives")).first()
        fit_count=int(fit_summary.rows)
        fit_positives=int(fit_summary.positives or 0)
        if fit_count < 1_000 or not 0 < fit_positives < fit_count:
            raise ValueError(f"Insufficient real labeled training rows: rows={fit_count}, positives={fit_positives}. Target and threshold were not changed.")
        print("FITTING_RANDOM_FOREST",fit_count,flush=True)
        model=Pipeline(stages=[VectorAssembler(inputCols=FEATURES,outputCol="features"),
            RandomForestClassifier(numTrees=40,maxDepth=7,maxBins=32,seed=42)]).fit(fitted)
        fitted.unpersist()
        evaluated=(model.transform(data.filter(F.col("split").isin("validation","test")))
                    .withColumn("probability_high_volatility",vector_to_array("probability")[1])
                    .drop("features","probability","prediction","rawPrediction")
                    .persist(StorageLevel.DISK_ONLY))
        threshold,validation_f1=select_threshold(evaluated.filter(F.col("split")=="validation"), args.target)
        test=evaluated.filter(F.col("split")=="test")
        rf=evaluate(test,"probability_high_volatility",threshold)
        baseline=evaluate(test,"baseline_score",1.0)
        brier=test.agg(F.avg(F.pow(F.col("probability_high_volatility")-F.col("label"),2))).first()[0]
        report={"horizon_minutes":HORIZON,"target":TARGETS[args.target],"target_kind":args.target,
            "model_uid":model.uid,"auc_num_bins":0,
            "historical_source":{"path":args.candles_path,"delta_version":source_version,"historical_only":args.historical_only},
            "training_sample_divisor":args.training_sample_divisor,
            "target_end_time_note":"Last target candle open time; its observation is final one minute later.",
            "cut_times_utc":{"train_end":args.train_cut,"validation_end":args.validation_cut},
            "split_rows":size,"split_clock_audit_utc":split_clock_audit,"label_counts_by_symbol_split":label_counts,"fit_rows":fit_count,"fit_positives":fit_positives,"classifier":"Spark MLlib RandomForestClassifier",
            "thresholds_training_only":thresholds_out,"prediction_threshold_selected_on_validation":threshold,
            "validation_f1_at_selected_threshold":validation_f1,"test_random_forest":rf|{"brier":brier},
            "test_recent_volatility_baseline":baseline,"probabilities_calibrated":False,"features":FEATURES}
        (test.withColumn("predict_high_volatility",F.col("probability_high_volatility")>=threshold)
             .withColumn("target_kind",F.lit(args.target))
             .withColumn("outcome_observed_at",F.col("outcome_due_at"))
             .withColumn("data_origin",F.lit("historical_holdout"))
             .withColumn("split",F.lit("test"))
             .write.format("delta").mode("overwrite").option("overwriteSchema","true").save(args.predictions_path))
        model.write().overwrite().save(args.model_path)
        args.report.parent.mkdir(parents=True,exist_ok=True)
        temp=args.report.with_suffix(".tmp")
        temp.write_text(json.dumps(report,indent=2)+"\n",encoding="utf-8")
        temp.replace(args.report)
        print(json.dumps(report,indent=2))
        print("BINANCE_VOLATILITY_MODEL_EVALUATED_ON_HOLDOUT")
        evaluated.unpersist()
        work.unpersist()
    finally:
        spark.stop()

if __name__=="__main__":
    main()
