#!/usr/bin/env python3
"""Score actual finalized live candles (or explicitly named replay) without future inputs."""
import argparse
import json
import sys
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from machine_learning.forecast.volatility import FEATURES, add_features, valid_features
from machine_learning.forecast.contract import DEFAULT_TARGET, TARGETS


def parse_args(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--candles-path",required=True)
    p.add_argument("--model-path",required=True)
    p.add_argument("--metrics",type=Path,required=True)
    p.add_argument("--output-path",required=True)
    p.add_argument("--origin",choices=("live_stream","historical_replay","exchange_backfill"),default="live_stream")
    p.add_argument("--last-minutes",type=int,default=240)
    args=p.parse_args(argv)
    if args.last_minutes<61 or Path(args.output_path).resolve() in {
            Path(args.candles_path).resolve(), Path(args.model_path).resolve()}:
        p.error("Use a separate output and request at least 61 minutes of input.")
    return args


def score(spark, args, model=None):
    """Write one forecast snapshot; the live refresh passes its already loaded model."""
    meta=json.loads(args.metrics.read_text(encoding="utf-8"))
    kind = meta.get("target_kind", DEFAULT_TARGET)
    if meta["features"]!=FEATURES or kind not in TARGETS:
        raise ValueError("The saved forecast feature contract differs.")
    candles=spark.read.format("delta").load(args.candles_path).filter(F.col("data_origin")==args.origin)
    latest=candles.agg(F.max(F.col("open_time").cast("long"))).first()[0]
    recent = candles if latest is None else candles.filter(
        F.col("open_time").cast("long") >= latest - (args.last_minutes - 1) * 60)
    inputs=valid_features(add_features(recent))
    threshold=float(meta["prediction_threshold_selected_on_validation"])
    model=model or PipelineModel.load(args.model_path)
    if meta.get("model_uid", model.uid) != model.uid:
        raise ValueError("The loaded model and forecast metrics come from different training runs.")
    scored=(model.transform(inputs)
        .select("symbol","open_time","decision_time","target_end_time","outcome_due_at","data_origin","close",
                vector_to_array("probability")[1].alias("probability_high_volatility"))
        .withColumn("target_kind", F.lit(kind))
        .withColumn("predict_high_volatility",F.col("probability_high_volatility")>=threshold)
        .persist())
    # Commit even an empty snapshot so earlier forecasts cannot survive a gap.
    scored.write.format("delta").mode("overwrite").option("overwriteSchema","true").save(args.output_path)
    count = scored.count()
    if not count:
        print("FORECAST_NOT_AVAILABLE: not enough consecutive observed candles.")
    print("BINANCE_FORECAST_SNAPSHOT",count,args.origin)


def main():
    args=parse_args()
    spark=(SparkSession.builder.appName("BinanceForecastCurrentMinutes")
        .config("spark.sql.session.timeZone","UTC")
        .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        score(spark, args)
    finally:
        spark.stop()

if __name__=="__main__":
    main()
