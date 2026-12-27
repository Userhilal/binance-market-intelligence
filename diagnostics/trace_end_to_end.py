"""Follow real Binance trades from an independent WebSocket to the dashboards.

A second connection to the public stream, separate from the producer, records the
trades of a few seconds. Each of them must then be found, unchanged, in Kafka, Bronze
and Silver; the candle of its minute must equal the official Binance one, carry its 21
variables, its anomaly score and its forecast, and reach PostgreSQL and Prometheus.
Read only. Run it on Windows while `delivery.ps1 -Action Live` is collecting.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
SYMBOLS = ("BTCUSDT", "ETHUSDT")
LAKE = Path("/home/jovyan/lakehouse")


def rows_in_container(request):
    """Runs inside the Spark container, with PyArrow only: no second Spark job."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    from diagnostics.check_live_tables import live_files
    from urllib.parse import unquote
    ids = {s: set(v) for s, v in request["ids"].items()}
    wanted = sorted({i for v in ids.values() for i in v})
    minutes = {s: datetime.fromisoformat(m) for s, m in request["minutes"].items()}
    result = {"versions": {}, "files": {}}

    def text(value):
        return value.isoformat() if isinstance(value, datetime) else str(value) if isinstance(value, Decimal) else value

    for layer, path in (("bronze", "bronze/binance_trades_realtime_v3"), ("silver", "silver/binance_trades_realtime_v3")):
        version, files = live_files(LAKE / path)
        found = []
        for name in files:
            file = pq.ParquetFile(LAKE / path / unquote(name))
            keep = [c for c in ("symbol", "trade_id", "price", "quantity", "source", "received_at_utc", "kafka_partition",
                                "kafka_offset", "kafka_timestamp", "ingested_at_utc", "silver_processed_at_utc") if c in file.schema_arrow.names]
            table = file.read(columns=keep, use_threads=False)
            table = table.filter(pc.is_in(table["trade_id"], value_set=pa.array(wanted, table["trade_id"].type)))
            partition = files[name]
            for row in table.to_pylist():
                row = {**partition, **row}
                if row["trade_id"] in ids.get(row["symbol"], ()):
                    found.append({k: text(v) for k, v in row.items()})
        result[layer], result["versions"][layer], result["files"][layer] = found, version, len(files)
    for layer, path in (("candles", "gold/binance_candles_1m_v3"), ("features", "gold/binance_features_1m_v3"),
                        ("scores", "gold/binance_anomaly_scores_v3"),
                        ("forecasts", "gold/binance_volatility_forecast_ledger_return-1pct-v2")):
        version, files = live_files(LAKE / path)
        found = []
        for name, partition in files.items():
            table = pq.ParquetFile(LAKE / path / unquote(name)).read(use_threads=False)
            table = table.filter(pc.is_in(pc.cast(table["open_time"], "timestamp[us, tz=UTC]"),
                                          value_set=pa.array(sorted(set(minutes.values())), "timestamp[us, tz=UTC]")))
            for row in table.to_pylist():
                row = {**partition, **row}
                if row["symbol"] in minutes and row["open_time"].astimezone(timezone.utc) == minutes[row["symbol"]]:
                    found.append({k: text(v) for k, v in row.items() if not isinstance(v, (list, dict))})
        result[layer], result["versions"][layer], result["files"][layer] = found, version, len(files)
    return result


async def listen(seconds):
    import websockets
    from streaming.common.trade_event import normalize_trade_event
    url = "wss://stream.binance.com:443/stream?streams=" + "/".join(f"{s.lower()}@trade" for s in SYMBOLS)
    seen = {}
    async with websockets.connect(url, open_timeout=20) as socket:
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            try:
                event = normalize_trade_event(json.loads(await asyncio.wait_for(socket.recv(), 1)))
            except asyncio.TimeoutError:
                continue
            if event:
                seen[event["symbol"], event["trade_id"]] = event
    return seen


def kafka_records(bootstrap, topic, wanted, since_ms):
    from confluent_kafka import Consumer, TopicPartition
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "end-to-end-trace", "enable.auto.commit": False})
    try:
        parts = consumer.list_topics(topic, timeout=10).topics[topic].partitions
        consumer.assign(consumer.offsets_for_times([TopicPartition(topic, p, since_ms) for p in parts], timeout=10))
        found, copies, deadline = {}, 0, time.monotonic() + 30
        while time.monotonic() < deadline and len(found) < len(wanted):
            message = consumer.poll(1.0)
            if message is None or message.error():
                continue
            event = json.loads(message.value())
            key = event["symbol"], event["trade_id"]
            if key in wanted:
                copies += key in found
                found[key] = dict(event, partition=message.partition(), offset=message.offset(), kafka_ms=message.timestamp()[1])
        return found, copies
    finally:
        consumer.close()


def utc(value):
    moment = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)


def get(url):
    with urllib.request.urlopen(url, timeout=20) as response:
        return json.load(response)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=20)
    parser.add_argument("--timeout-minutes", type=int, default=10)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    state = json.loads((ROOT / ".delivery/state.json").read_text(encoding="utf-8"))
    project, ports = state["project"], state["ports"]
    checks = {}

    def check(name, ok, detail=None):
        checks[name] = dict(passed=bool(ok), detail=detail)
        print("PASS" if ok else "FAIL", name, "" if detail is None else detail, flush=True)

    # Listen inside a single minute, so that every trade belongs to the same candle.
    time.sleep((60 - time.time() % 60 + 5) if time.time() % 60 > 50 - args.seconds else 0)
    started = time.time()
    seen = asyncio.run(listen(args.seconds))
    minute = datetime.fromtimestamp(started, timezone.utc).replace(second=0, microsecond=0)
    seen = {k: e for k, e in seen.items() if minute.timestamp() * 1000 <= e["trade_time_ms"] < minute.timestamp() * 1000 + 60000}
    ids = {s: [i for symbol, i in seen if symbol == s] for s in SYMBOLS}
    print("independent WebSocket:", {s: len(v) for s, v in ids.items()}, "trades of minute", minute.isoformat(), flush=True)
    if not all(ids.values()):
        raise SystemExit("No real trade received on one market; nothing can be concluded")

    kafka, copies = kafka_records(f"127.0.0.1:{ports['KAFKA']}", "binance.trades.realtime.v1", set(seen), int(started * 1000) - 60000)
    check("every observed trade is in Kafka", len(kafka) == len(seen), f"{len(kafka)}/{len(seen)}")
    same = ("price", "quantity", "buyer_maker", "trade_time_ms")
    check("same price, quantity, side and time in Kafka", all(all(kafka[k][f] == e[f] for f in same) for k, e in seen.items() if k in kafka))

    query = (f"SELECT symbol, measure, value, export_utc FROM market.observations WHERE event_utc = '{minute.isoformat()}' "
             "AND data_origin = 'live_stream' AND measure IN ('open_usdt','high_usdt','low_usdt','close_usdt','trade_count','iforest_score','kmeans_score')").replace("\n", " ")
    deadline, database, shown_at = time.monotonic() + args.timeout_minutes * 60, {}, None
    while time.monotonic() < deadline:
        lines = subprocess.check_output(["docker", "exec", f"{project}-market-db-1", "psql", "-U", "binance_admin", "-d", "binance",
                                         "-At", "-F", "|", "-c", query], text=True, encoding="utf-8").splitlines()
        database = {tuple(line.split("|")[:2]): float(line.split("|")[2]) for line in lines}
        if len(database) >= 14:
            shown_at = datetime.now(timezone.utc)
            break
        time.sleep(5)
    check("candle and scores of both markets published to Superset's database", shown_at is not None, f"{len(database)}/14 values")

    request = dict(ids=ids, minutes={s: minute.isoformat() for s in SYMBOLS})
    answer = subprocess.run(["docker", "exec", "-i", f"{project}-spark-1", "python", "/home/jovyan/work/diagnostics/trace_end_to_end.py", "--inside"],
                            input=json.dumps(request), capture_output=True, text=True, encoding="utf-8")
    if answer.returncode:
        raise SystemExit(answer.stderr[-2000:])
    lake = json.loads(answer.stdout.splitlines()[-1])
    trades = {}
    for layer in ("bronze", "silver"):
        trades[layer] = {(r["symbol"], r["trade_id"]): r for r in lake[layer]}
        check(f"every observed trade is in {layer.capitalize()}", set(trades[layer]) == set(seen), f"{len(trades[layer])}/{len(seen)}")
        check(f"same price and quantity in {layer.capitalize()}",
              all(Decimal(r["price"]) == Decimal(seen[k]["price"]) and Decimal(r["quantity"]) == Decimal(seen[k]["quantity"])
                  for k, r in trades[layer].items()))
    check("each trade appears once in Silver", len(lake["silver"]) == len(trades["silver"]))

    from machine_learning.features.contract import FEATURES
    timeline = {}
    for symbol in SYMBOLS:
        one = {layer: [r for r in lake[layer] if r["symbol"] == symbol] for layer in ("candles", "features", "scores", "forecasts")}
        check(f"{symbol}: one candle, one feature row, one score, one forecast", all(len(v) == 1 for v in one.values()),
              {k: len(v) for k, v in one.items()})
        if not all(one.values()):
            continue
        candle, features, score, forecast = (one[k][0] for k in ("candles", "features", "scores", "forecasts"))
        start = int(minute.timestamp() * 1000)
        official = get(f"https://data-api.binance.vision/api/v3/klines?symbol={symbol}&interval=1m&startTime={start}&limit=1")[0]
        pairs = dict(open=1, high=2, low=3, close=4, base_volume=5)
        check(f"{symbol}: rebuilt candle equals the official one", candle["trade_count"] == official[8] and
              all(abs(candle[f] - float(official[i])) <= 1e-9 * max(1.0, abs(float(official[i]))) for f, i in pairs.items()),
              {f: candle[f] for f in (*pairs, "trade_count")})
        check(f"{symbol}: 21 finite variables", all(isinstance(features.get(n), (int, float)) and abs(features[n]) < 1e12 for n in FEATURES))
        check(f"{symbol}: score and probability in PostgreSQL equal Delta",
              abs(database.get((symbol, "iforest_score"), -1) - score["iforest_score"]) < 1e-12
              and abs(database.get((symbol, "kmeans_score"), -1) - score["kmeans_distance_score"]) < 1e-12)
        proxy = f"http://127.0.0.1:{ports['GRAFANA']}/api/datasources/proxy/uid/binance-prometheus/api/v1/query?"
        series = get(proxy + urllib.parse.urlencode({"query": f'binance_live_close_usdt{{symbol="{symbol}"}}[12m]'}))["data"]["result"]
        check(f"{symbol}: candle close seen by Grafana", any(float(v) == candle["close"] for s in series for _, v in s["values"]), candle["close"])
        key = max(k for k in seen if k[0] == symbol)
        base = seen[key]["trade_time_ms"] / 1000
        closed = minute.timestamp() + 60
        silver, bronze = trades["silver"].get(key), trades["bronze"].get(key)
        timeline[symbol] = dict(
            trade_id=key[1], price=seen[key]["price"], quantity=seen[key]["quantity"],
            executed_at_binance=datetime.fromtimestamp(base, timezone.utc).isoformat(),
            kafka=dict(partition=kafka[key]["partition"], offset=kafka[key]["offset"]) if key in kafka else None,
            seconds_after_trade=dict(received=round(utc(kafka[key]["received_at_utc"]).timestamp() - base, 2) if key in kafka else None,
                                     kafka=round(kafka[key]["kafka_ms"] / 1000 - base, 2) if key in kafka else None,
                                     bronze=round(utc(bronze["ingested_at_utc"]).timestamp() - base, 1) if bronze else None,
                                     silver=round(utc(silver["silver_processed_at_utc"]).timestamp() - base, 1) if silver else None),
            seconds_after_minute_closed=dict(gold=round(utc(candle["updated_at_utc"]).timestamp() - closed, 1),
                                             score=round(utc(score["scored_at_utc"]).timestamp() - closed, 1),
                                             forecast=round(utc(forecast["recorded_at_utc"]).timestamp() - closed, 1),
                                             superset_database=round(shown_at.timestamp() - closed, 1) if shown_at else None),
            anomaly=dict(alert=bool(score["anomaly_alert"]), iforest_score=score["iforest_score"],
                         kmeans_distance=score["kmeans_distance_score"], model_version=score["model_version"]),
            risk=dict(probability=forecast["probability_high_volatility"], high_risk=bool(forecast["predict_high_volatility"]),
                      model_uid=forecast["model_uid"], issued_before_deadline=utc(forecast["recorded_at_utc"]) < utc(forecast["outcome_due_at"])))
    report = dict(verified_at_utc=datetime.now(timezone.utc).isoformat(), minute_utc=minute.isoformat(),
                  trades_observed={s: len(v) for s, v in ids.items()}, kafka_copies=copies, delta_versions=lake["versions"],
                  delta_files=lake["files"], checks=checks, timeline=timeline, passed=all(c["passed"] for c in checks.values()))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(json.dumps(timeline, indent=1))
    print("END_TO_END_TRACE_" + ("PASSED" if report["passed"] else "FAILED"))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    if "--inside" in sys.argv:
        print(json.dumps(rows_in_container(json.load(sys.stdin))))
    else:
        raise SystemExit(main())
