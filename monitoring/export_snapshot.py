#!/usr/bin/env python3
"""Export a bounded atomic dashboard snapshot from actual Spark/Delta tables."""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window, functions as F


def parse_args(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--candles",required=True)
    p.add_argument("--scores")
    p.add_argument("--alerts")
    p.add_argument("--holdout-predictions")
    p.add_argument("--forward-predictions")
    p.add_argument("--metrics",type=Path)
    p.add_argument("--convergence-audit",type=Path)
    p.add_argument("--output",required=True,type=Path)
    p.add_argument("--limit-per-symbol-and-origin",type=int,default=500)
    args=p.parse_args(argv)
    if not 1<=args.limit_per_symbol_and_origin<=10_000:
        p.error("limit-per-symbol-and-origin must be in [1, 10000]")
    return args


def write_snapshot(spark, args, cache=None):
    """Export one atomic snapshot; reused by the long-lived live refresh.

    cache keeps the rows of each table by Delta version, so that a table without
    a new commit is not read again.
    """
    cache = {} if cache is None else cache
    def export(path,fields):
        if not path or not DeltaTable.isDeltaTable(spark,path):
            return None
        version=DeltaTable.forPath(spark,path).history(1).select("version").first()["version"]
        if cache.get(path,{}).get("delta_version")==version:
            return cache[path]
        frame=spark.read.format("delta").option("versionAsOf",version).load(path)
        order=Window.partitionBy("symbol","data_origin").orderBy(F.col("open_time").desc())
        selected=[c for c in fields if c in frame.columns]
        frame=(frame.withColumn("_rn",F.row_number().over(order))
                .where(F.col("_rn")<=args.limit_per_symbol_and_origin).select(*selected).orderBy("symbol","open_time"))
        for name, dtype in frame.dtypes:
            if dtype.startswith("timestamp"):
                frame=frame.withColumn(name,F.date_format(name,"yyyy-MM-dd'T'HH:mm:ss'Z'"))
        cache[path]={"delta_version":version,"rows":[json.loads(row) for row in frame.toJSON().collect()]}
        return cache[path]

    meta=json.loads(args.metrics.read_text()) if args.metrics and args.metrics.is_file() else None

    def current_model(table):
        # The ledger keeps forecasts of earlier models; the report describes only one.
        if table is None or not (meta or {}).get("model_uid"):
            return table
        return table|{"rows":[r for r in table["rows"] if r.get("model_uid",meta["model_uid"])==meta["model_uid"]]}

    common=("symbol","open_time","data_origin")
    snapshot={"generated_at":datetime.now(timezone.utc).isoformat(),"timezone":"UTC",
      "candles":export(args.candles,(*common,"open","high","low","close","base_volume","quote_volume","trade_count","taker_buy_ratio")),
      "scores":export(args.scores,(*common,"iforest_score","kmeans_distance_score","rule_alert","anomaly_alert","alert_severity",
                "model_version","scored_at_utc")),
      "alerts":export(args.alerts,(*common,"close","alert_id","alert_sources","alert_severity","iforest_score","kmeans_distance_score")),
      "holdout":export(args.holdout_predictions,(*common,"decision_time","target_end_time","outcome_observed_at","future_rv_5m",
                "target_kind","future_abs_return_5m","outcome_due_at",
                "label","label_threshold","probability_high_volatility","predict_high_volatility")),
      "forecasts":current_model(export(args.forward_predictions,(*common,"decision_time","target_end_time","target_kind","outcome_due_at",
                "probability_high_volatility","predict_high_volatility","predicted_at_utc","model_uid"))),
      "metrics":meta,
      "convergence":json.loads(args.convergence_audit.read_text()) if args.convergence_audit and args.convergence_audit.is_file() else None}
    if not snapshot["candles"] or not snapshot["candles"]["rows"]:
        raise ValueError("No real candles available; no dashboard snapshot was published.")
    snapshot["generated_at"] = datetime.now(timezone.utc).isoformat()
    target = (snapshot["metrics"] or {}).get("target_kind", "realized-p90")  # archived reports omit the field
    for key in ("holdout", "forecasts"):
        if any(row.get("target_kind", "realized-p90") != target for row in (snapshot[key] or {}).get("rows", [])):
            raise ValueError(f"Forecast target mismatch in {key}")
    args.output.parent.mkdir(parents=True,exist_ok=True)
    temp=args.output.with_suffix(".tmp")
    temp.write_text(json.dumps(snapshot,allow_nan=False),encoding="utf-8")
    temp.replace(args.output)
    print(f"BINANCE_DASHBOARD_SNAPSHOT_WRITTEN {len(snapshot['candles']['rows'])} real candles")


def main():
    args=parse_args()
    spark=(SparkSession.builder.appName("BinanceDashboardSnapshot")
        .config("spark.sql.session.timeZone","UTC")
        .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        write_snapshot(spark, args)
    finally:
        spark.stop()

if __name__=="__main__":
    main()
