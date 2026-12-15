#!/usr/bin/env python3
"""Replay checksum-verified real Binance trades into an isolated Kafka topic."""
import argparse
import csv
import hashlib
import heapq
import io
import json
import os
import sys
import zipfile
from collections import Counter
from datetime import date, datetime, time, timezone
from pathlib import Path

from confluent_kafka import Producer
from dotenv import dotenv_values

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from streaming.common.trade_event import normalize_trade_event


def iter_trades(path, symbol, begin, end):
    expected = path.with_name(path.name+".CHECKSUM").read_text(encoding="utf-8").split()[0].lower()
    with path.open("rb") as archive_file:
        if hashlib.file_digest(archive_file,"sha256").hexdigest()!=expected:
            raise ValueError(f"Binance checksum mismatch: {path.name}")
    with zipfile.ZipFile(path) as zipped:
        members=[n for n in zipped.namelist() if n.endswith(".csv")]
        if len(members)!=1:
            raise ValueError(f"Expected one Binance trades CSV in {path.name}")
        with zipped.open(members[0]) as source:
            for row in csv.reader(io.TextIOWrapper(source,encoding="utf-8")):
                trade_id,price,quantity,_quote,timestamp,maker,*_=row
                if not timestamp.isdecimal():
                    continue
                epoch=int(timestamp)
                ts=epoch//1000 if epoch>=10**15 else epoch
                if ts<begin:
                    continue
                if ts>=end:
                    break
                if maker.casefold() not in ("true","false"):
                    raise ValueError(f"Invalid maker flag in official archive {path.name}")
                yield ts,symbol,int(trade_id),price,quantity,maker.casefold()=="true"


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--archive-dir",type=Path,required=True)
    p.add_argument("--date",type=date.fromisoformat,required=True)
    p.add_argument("--start",type=time.fromisoformat,default=time(0,0),help="Start time UTC")
    p.add_argument("--minutes",type=int,required=True)
    p.add_argument("--kafka-bootstrap",required=True)
    p.add_argument("--topic",required=True,help="Explicit isolated replay topic; cannot be the live topic")
    args=p.parse_args()
    config = dotenv_values(Path(__file__).resolve().parents[2] / ".env")
    live_topic = os.environ.get("KAFKA_TOPIC_REALTIME", config.get("KAFKA_TOPIC_REALTIME"))
    if (args.topic in {live_topic, "binance.trades.realtime.v1", "binance.anomalies.realtime.v1"}
            or args.start.tzinfo is not None or args.start.second or args.start.microsecond
            or not 1 <= args.minutes <= 1440):
        p.error("Use an isolated Kafka topic and a 1–1440 minute interval starting on a UTC minute boundary.")
    begin=int(datetime.combine(args.date,args.start,timezone.utc).timestamp()*1000)
    end=begin+args.minutes*60_000
    if end>int(datetime.combine(args.date,time(0,0),timezone.utc).timestamp()*1000)+86_400_000:
        p.error("Interval crosses the downloaded UTC archive date.")
    producer=Producer({"bootstrap.servers":args.kafka_bootstrap,"compression.type":"lz4","linger.ms":20,
                       "enable.idempotence":True, "acks":"all",
                       "message.timeout.ms":30_000})
    errors=[]; counts=Counter()
    def delivered(err,_):
        if err:
            errors.append(str(err))
    streams=[iter_trades(args.archive_dir/f"{s}-trades-{args.date.isoformat()}.zip",s,begin,end)
             for s in ("BTCUSDT","ETHUSDT")]
    for ts,symbol,tid,price,qty,maker in heapq.merge(*streams):
        event=normalize_trade_event({"data":{"e":"trade","s":symbol,"t":tid,"E":ts,"T":ts,"p":price,"q":qty,"m":maker}})
        event["source"]="binance_vision_trade_replay"
        if errors:
            raise RuntimeError(f"Kafka rejected replay: {errors[0]}")
        while True:
            try:
                producer.produce(args.topic,key=symbol,value=json.dumps(event,separators=(",",":")),on_delivery=delivered)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)
        counts[symbol]+=1
    pending=producer.flush(60)
    if errors or pending or len(counts)!=2:
        raise RuntimeError(f"Incomplete replay: {errors[:3]}, {pending=}, {counts=}")
    print("BINANCE_VISION_REAL_TRADES_REPLAYED",dict(counts))

if __name__=="__main__":
    main()
