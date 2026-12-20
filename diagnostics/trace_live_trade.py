"""Trace captured public WebSocket observations through version-pinned Delta tables.
Read-only diagnostic: no model training, data repair or checkpoint modification.
Run after a clean stop to avoid adding a Spark driver to the active workload.
"""
import argparse,json,sys
from datetime import datetime,timezone
from decimal import Decimal
from pathlib import Path
from pyspark.sql import SparkSession,functions as F
from delta.tables import DeltaTable
LAKE="/home/jovyan/lakehouse"

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--observations",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    args=p.parse_args()
    if args.output.exists():raise ValueError("Existing trace preserved; select a new output")
    captured=json.loads(args.observations.read_text(encoding="utf-8"))
    spark=SparkSession.builder.appName("ReadOnlyPublicTradeTrace").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    paths=dict(bronze="/bronze/binance_trades_realtime_v3",silver="/silver/binance_trades_realtime_v3",
               candle="/gold/binance_candles_1m_v3",score="/gold/binance_anomaly_scores_v3")
    versions={};frames={};traces=[]
    try:
        for key,suffix in paths.items():
            path=LAKE+suffix
            version=int(DeltaTable.forPath(spark,path).history(1).first()["version"])
            versions[key]=version
            frames[key]=spark.read.format("delta").option("versionAsOf",version).load(path)
        for symbol,event in captured["events"].items():
            if symbol not in ("BTCUSDT","ETHUSDT") or event["source"]!="binance_spot_websocket":
                raise ValueError("Expected identified public live observations")
            minute=datetime.fromtimestamp(event["trade_time_ms"]/1000,timezone.utc).replace(second=0,microsecond=0)
            records={}
            for key,frame in frames.items():
                condition=(F.col("symbol")==symbol)
                if key in ("bronze","silver"):condition=condition & (F.col("trade_id")==int(event["trade_id"]))
                else:condition=condition & (F.col("open_time")==F.lit(minute))
                rows=[json.loads(x) for x in frame.filter(condition).limit(2).toJSON().collect()]
                if len(rows)!=1:raise ValueError(f"{symbol} {key}: expected one actual record, got {len(rows)}")
                records[key]=rows[0]
            for key in ("bronze","silver"):
                if Decimal(records[key]["price"])!=Decimal(event["price"]) or Decimal(records[key]["quantity"])!=Decimal(event["quantity"]):
                    raise ValueError("Captured price/quantity differs from the durable event")
            if records["candle"]["data_origin"]!="live_stream" or records["score"]["data_origin"]!="live_stream":
                raise ValueError("A REST or replay row cannot stand in for the live trace")
            if not records["candle"]["low"]<=float(event["price"])<=records["candle"]["high"]:
                raise ValueError("Trade outside its actual candle range")
            traces.append(dict(symbol=symbol,trade_id=event["trade_id"],open_time_utc=minute.isoformat(),
                               observation=event,records=records))
        report=dict(verified_at_utc=datetime.now(timezone.utc).isoformat(),delta_versions=versions,traces=traces,
                    scope="Exact captured event, canonical trade ID in Bronze/Silver, closed trade-derived Gold candle and detector score; UI publication checked separately")
        args.output.parent.mkdir(parents=True,exist_ok=True)
        args.output.write_text(json.dumps(report,indent=2)+"\n",encoding="utf-8")
        print("PUBLIC_LIVE_TRADE_TRACE_VERIFIED",len(traces),json.dumps(versions))
    finally:spark.stop()
if __name__=="__main__":main()
