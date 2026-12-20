#!/usr/bin/env python3
"""Export a bounded atomic dashboard snapshot from actual Spark/Delta tables."""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window, functions as F


def main(argv=None, session=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--candles",required=True)
    p.add_argument("--candle-view",choices=("canonical_unified","trade_derived_gold"),default="canonical_unified")
    p.add_argument("--scores")
    p.add_argument("--alerts")
    p.add_argument("--holdout-predictions")
    p.add_argument("--forward-predictions")
    p.add_argument("--outcomes")
    p.add_argument("--live-outcome-report", type=Path)
    p.add_argument("--metrics",type=Path)
    p.add_argument("--convergence-audit",type=Path)
    p.add_argument("--output",required=True,type=Path)
    p.add_argument("--limit-per-symbol-and-origin",type=int,default=500)
    args=p.parse_args(argv)
    if not 1<=args.limit_per_symbol_and_origin<=10_000:
        p.error("limit-per-symbol-and-origin must be in [1, 10000]")
    spark=session or (SparkSession.builder.appName("BinanceDashboardSnapshot")
        .config("spark.sql.session.timeZone","UTC")
        .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    def export(path,fields):
        if not path or not DeltaTable.isDeltaTable(spark,path):
            return None
        version=DeltaTable.forPath(spark,path).history(1).select("version").first()["version"]
        frame=spark.read.format("delta").option("versionAsOf",version).load(path)
        order=Window.partitionBy("symbol","data_origin").orderBy(F.col("open_time").desc())
        selected=[c for c in fields if c in frame.columns]
        frame=(frame.withColumn("_rn",F.row_number().over(order))
                .where(F.col("_rn")<=args.limit_per_symbol_and_origin).select(*selected).orderBy("symbol","open_time"))
        for name, dtype in frame.dtypes:
            if dtype.startswith("timestamp"):
                frame=frame.withColumn(name,F.date_format(name,"yyyy-MM-dd'T'HH:mm:ss'Z'"))
        return {"delta_version":version,"rows":[json.loads(row) for row in frame.toJSON().collect()]}

    common=("symbol","open_time","data_origin")
    try:
        snapshot={"generated_at":datetime.now(timezone.utc).isoformat(),"timezone":"UTC","candle_view":args.candle_view,
          "candles":export(args.candles,(*common,"open","high","low","close","base_volume","quote_volume","trade_count","taker_buy_ratio")),
          "scores":export(args.scores,(*common,"iforest_score","kmeans_distance_score","rule_alert","anomaly_alert","alert_severity")),
          "alerts":export(args.alerts,(*common,"close","alert_id","alert_sources","alert_severity","iforest_score","kmeans_distance_score")),
          "holdout":export(args.holdout_predictions,(*common,"decision_time","target_end_time","outcome_observed_at","future_rv_5m",
                    "target_kind","future_abs_return_5m","outcome_due_at",
                    "label","label_threshold","probability_high_volatility","predict_high_volatility")),
          "forecasts":export(args.forward_predictions,(*common,"decision_time","target_end_time","target_kind","outcome_due_at","issued_at_utc","recorded_at_utc","model_uid",
                    "probability_high_volatility","predict_high_volatility")),
          "outcomes":export(args.outcomes,(*common,"decision_time","outcome_due_at","issued_at_utc","recorded_at_utc","outcome_observed_at","model_uid","target_kind","label","label_threshold","future_rv_5m","future_abs_return_5m","probability_high_volatility","predict_high_volatility")),
          "metrics":json.loads(args.metrics.read_text(encoding="utf-8")) if args.metrics and args.metrics.is_file() else None,
          "convergence":json.loads(args.convergence_audit.read_text(encoding="utf-8")) if args.convergence_audit and args.convergence_audit.is_file() else None,
          "live_outcome_metrics":json.loads(args.live_outcome_report.read_text(encoding="utf-8")) if args.live_outcome_report and args.live_outcome_report.is_file() else None}
        if snapshot["candles"] is None:
            raise ValueError("No candle Delta table available; no snapshot was published.")
        # Keep only scores/alerts whose live candle is still canonical in this view.
        live_keys = {(r["symbol"],r["open_time"]) for r in snapshot["candles"]["rows"] if r["data_origin"]=="live_stream"}
        for key in ("scores", "alerts"):
            if snapshot[key]:
                snapshot[key]["rows"] = [r for r in snapshot[key]["rows"]
                    if r["data_origin"] != "live_stream" or (r["symbol"], r["open_time"]) in live_keys]
        snapshot["generated_at"] = datetime.now(timezone.utc).isoformat()
        target = (snapshot["metrics"] or {}).get("target_kind", "realized-p90")
        if snapshot["outcomes"] and snapshot["metrics"]:
            snapshot["outcomes"]["rows"] = [r for r in snapshot["outcomes"]["rows"] if r.get("model_uid") == snapshot["metrics"].get("model_uid")]
        for key in ("holdout", "forecasts"):
            if any(row.get("target_kind", "realized-p90") != target for row in (snapshot[key] or {}).get("rows", [])):
                raise ValueError(f"Forecast target mismatch in {key}")
        args.output.parent.mkdir(parents=True,exist_ok=True)
        temp=args.output.with_suffix(".tmp")
        temp.write_text(json.dumps(snapshot,allow_nan=False),encoding="utf-8")
        temp.replace(args.output)
        print(f"BINANCE_DASHBOARD_SNAPSHOT_WRITTEN {len(snapshot['candles']['rows'])} real candles")
    finally:
        if session is None:
            spark.stop()

if __name__=="__main__":
    main()
