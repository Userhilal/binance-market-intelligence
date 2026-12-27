#!/usr/bin/env python3
"""Export a bounded atomic dashboard snapshot from actual Spark/Delta tables."""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession, Window, functions as F


COMMON=("symbol","open_time","data_origin")
CANDLE_FIELDS=(*COMMON,"open","high","low","close","base_volume","quote_volume","trade_count","taker_buy_ratio")
SCORE_FIELDS=(*COMMON,"iforest_score","kmeans_distance_score","rule_alert","anomaly_alert","alert_severity","model_version","scored_at_utc")
ALERT_FIELDS=(*COMMON,"close","alert_id","alert_sources","alert_severity","iforest_score","kmeans_distance_score")
FORECAST_FIELDS=(*COMMON,"decision_time","target_end_time","target_kind","outcome_due_at","issued_at_utc","recorded_at_utc","model_uid",
                 "probability_high_volatility","predict_high_volatility")


def committed_version(path):
    """Latest committed Delta version from the local log, without a Spark job."""
    return max(int(f.name[:20]) for f in (Path(path)/"_delta_log").iterdir()
               if f.name.endswith(".json") and f.name[:20].isdigit() and len(f.name)==25)


def plain(row, fields):
    """Same JSON shape as DataFrame.toJSON: nulls omitted, UTC timestamps to the second."""
    result={}
    for name in fields:
        value=row.get(name)
        if value is None:
            continue
        if isinstance(value,datetime):
            # Spark collects naive datetimes in the driver zone, pinned to TZ=UTC.
            value=(value if value.tzinfo is None else value.astimezone(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ")
        result[name]=value
    return result


class LiveView:
    """Rows already committed to Delta by the sole live writer.

    Loaded once from Delta at startup, then extended with each committed
    batch. A restart rebuilds it from Delta, so it is never a source of truth.
    """
    def __init__(self, snapshot, limit=500):
        self.base=snapshot; self.limit=limit

    def merge(self, table, path, rows, fields):
        current=self.base.get(table) or {"rows":[]}
        index={(r["symbol"],r["open_time"],r["data_origin"]):r for r in current["rows"]}
        for row in rows:
            item=plain(row,fields); index[item["symbol"],item["open_time"],item["data_origin"]]=item
        groups={}
        for key in sorted(index):
            groups.setdefault((key[0],key[2]),[]).append(index[key])
        kept=[r for group in groups.values() for r in group[-self.limit:]]
        self.base[table]={"delta_version":committed_version(path),"rows":sorted(kept,key=lambda r:(r["symbol"],r["open_time"]))}

    def replace(self, table, path, rows, fields):
        self.base[table]={"delta_version":committed_version(path),"rows":[plain(r,fields) for r in rows]}

    def publish(self, args):
        write(finalize(dict(self.base),args),args.output)


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8")) if path and path.is_file() else None


def finalize(snapshot, args):
    snapshot["metrics"]=read_json(args.metrics)
    snapshot["convergence"]=read_json(args.convergence_audit)
    snapshot["live_outcome_metrics"]=read_json(args.live_outcome_report)
    if snapshot["candles"] is None:
        raise ValueError("No candle Delta table available; no snapshot was published.")
    # Keep only scores/alerts whose live candle is still canonical in this view.
    live_keys = {(r["symbol"],r["open_time"]) for r in snapshot["candles"]["rows"] if r["data_origin"]=="live_stream"}
    for key in ("scores", "alerts"):
        if snapshot[key]:
            snapshot[key] = snapshot[key] | {"rows": [r for r in snapshot[key]["rows"]
                if r["data_origin"] != "live_stream" or (r["symbol"], r["open_time"]) in live_keys]}
    target = (snapshot["metrics"] or {}).get("target_kind", "realized-p90")
    if snapshot["outcomes"] and snapshot["metrics"]:
        snapshot["outcomes"] = snapshot["outcomes"] | {"rows": [r for r in snapshot["outcomes"]["rows"]
            if r.get("model_uid") == snapshot["metrics"].get("model_uid")]}
    for key in ("holdout", "forecasts"):
        if any(row.get("target_kind", "realized-p90") != target for row in (snapshot[key] or {}).get("rows", [])):
            raise ValueError(f"Forecast target mismatch in {key}")
    snapshot["generated_at"] = datetime.now(timezone.utc).isoformat()
    return snapshot


def write(snapshot, output):
    output.parent.mkdir(parents=True,exist_ok=True)
    temp=output.with_suffix(".tmp")
    temp.write_text(json.dumps(snapshot,allow_nan=False),encoding="utf-8")
    temp.replace(output)
    print(f"BINANCE_DASHBOARD_SNAPSHOT_WRITTEN {len(snapshot['candles']['rows'])} real candles",flush=True)


def parse(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--candles",required=True)
    p.add_argument("--candle-view",choices=("canonical_unified","trade_derived_gold"),default="canonical_unified")
    p.add_argument("--scores")
    p.add_argument("--alerts")
    p.add_argument("--holdout-predictions")
    p.add_argument("--forward-predictions")
    p.add_argument("--issued", help="Durable prospective ledger: every recorded forecast, expired or not")
    p.add_argument("--outcomes")
    p.add_argument("--live-outcome-report", type=Path)
    p.add_argument("--metrics",type=Path)
    p.add_argument("--convergence-audit",type=Path)
    p.add_argument("--output",required=True,type=Path)
    p.add_argument("--limit-per-symbol-and-origin",type=int,default=500)
    args=p.parse_args(argv)
    if not 1<=args.limit_per_symbol_and_origin<=10_000:
        p.error("limit-per-symbol-and-origin must be in [1, 10000]")
    return args


def main(argv=None, session=None):
    args=parse(argv)
    write(finalize(load_tables(args,session),args),args.output)


def load_tables(args, session=None, only=None):
    spark=session or (SparkSession.builder.appName("BinanceDashboardSnapshot")
        .config("spark.sql.session.timeZone","UTC")
        .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    def export(path,fields,name):
        if (only and name not in only) or not path or not DeltaTable.isDeltaTable(spark,path):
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

    try:
        return {"generated_at":datetime.now(timezone.utc).isoformat(),"timezone":"UTC","candle_view":args.candle_view,
          "candles":export(args.candles,CANDLE_FIELDS,"candles"),
          "scores":export(args.scores,SCORE_FIELDS,"scores"),
          "alerts":export(args.alerts,ALERT_FIELDS,"alerts"),
          "holdout":export(args.holdout_predictions,(*COMMON,"decision_time","target_end_time","outcome_observed_at","future_rv_5m",
                    "target_kind","future_abs_return_5m","outcome_due_at",
                    "label","label_threshold","probability_high_volatility","predict_high_volatility"),"holdout"),
          "forecasts":export(args.forward_predictions,FORECAST_FIELDS,"forecasts"),
          "issued":export(args.issued,FORECAST_FIELDS,"issued"),
          "outcomes":export(args.outcomes,(*COMMON,"decision_time","outcome_due_at","issued_at_utc","recorded_at_utc","outcome_observed_at","model_uid","target_kind","label","label_threshold","future_rv_5m","future_abs_return_5m","probability_high_volatility","predict_high_volatility"),"outcomes")}
    finally:
        if session is None:
            spark.stop()

if __name__=="__main__":
    main()
