"""Check one UTC day of the live stream against Binance, read-only, and save the result.

Two steps, because Delta is read in the Spark container and Kafka from Windows:
  docker exec -w /home/jovyan/work binance-spark-1 python tests/verify_live_stream.py delta --day 2026-12-26 --output <file.json>
  python tests/verify_live_stream.py kafka --output <file.json>
"""
import argparse
import json
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
TOPIC = "binance.anomalies.realtime.v1"


def active_files(table):
    """List the files of the current Delta version from its transaction log."""
    import pyarrow.parquet as pq
    log, files, version = table / "_delta_log", set(), -1
    checkpoints = sorted({f.name.split(".")[0] for f in log.glob("*.checkpoint*.parquet")})
    if checkpoints:
        version = int(checkpoints[-1])
        for part in log.glob(checkpoints[-1] + ".checkpoint*.parquet"):
            files.update(r["add"]["path"] for r in pq.read_table(part, columns=["add"]).to_pylist()
                         if r["add"] and r["add"].get("path"))
    for commit in sorted(log.glob("*.json")):
        if not commit.stem.isdigit() or int(commit.stem) <= version:
            continue
        for line in commit.read_text().splitlines():
            action = json.loads(line)
            if "add" in action:
                files.add(action["add"]["path"])
            if "remove" in action:
                files.discard(action["remove"]["path"])
    return [table / urllib.parse.unquote(f) for f in files]


def read(table, columns=None, modified_since=0):
    import pandas as pd
    import pyarrow.parquet as pq
    parts = [pq.read_table(f, columns=columns, partitioning=None).to_pandas()
             for f in active_files(table) if f.stat().st_mtime >= modified_since]
    return pd.concat(parts, ignore_index=True)


def official_klines(symbol, start_ms, end_ms):
    rows = []
    while start_ms <= end_ms:
        url = (f"https://api.binance.com/api/v3/klines?symbol={symbol}&interval=1m"
               f"&startTime={start_ms}&endTime={end_ms}&limit=1000")
        with urllib.request.urlopen(url, timeout=20) as response:
            page = json.load(response)
        if not page:
            break
        rows += page
        start_ms = page[-1][0] + 60_000
    return {row[0]: row for row in rows}


def same_candle(ours, row):
    close = lambda a, b: abs(a - b) <= 1e-9 * max(abs(b), 1e-12)  # noqa: E731
    return ([ours.open, ours.high, ours.low, ours.close] == [float(v) for v in row[1:5]]
            and ours.trade_count == row[8] and close(ours.base_volume, float(row[5]))
            and close(ours.quote_volume, float(row[7])))


def feature_parity(features, symbol):
    """Recompute the 21 live variables from Binance's own candles, with the NumPy batch code."""
    import numpy as np
    from machine_learning.features.contract import FEATURES, WARMUP_MINUTES
    from tests.verify_history import engineer
    rows = features[features.symbol == symbol].sort_values("open_time")
    stamps = (rows.open_time.astype("int64") // 1_000).to_numpy() if rows.open_time.dt.unit == "ns" else (
        rows.open_time.astype("int64").to_numpy())
    first, last = int(stamps[0] // 1000), int(stamps[-1] // 1000)
    official = official_klines(symbol, first - WARMUP_MINUTES * 60_000, last)
    table = np.array([[r[0] * 1000, *(float(r[i]) for i in (4, 5, 7, 8, 9))] for _, r in sorted(official.items())])
    position = np.searchsorted(table[:, 0], stamps)
    if not np.array_equal(table[position, 0], stamps) or np.diff(table[:, 0]).max() != 60_000_000:
        raise ValueError("Official candles do not cover the live variables")
    expected = engineer(table.T)
    differences = {n: float(np.max(np.abs(rows[n].to_numpy(dtype=float) - expected[n][position]))) for n in FEATURES}
    same = all(np.allclose(rows[n].to_numpy(dtype=float), expected[n][position], rtol=1e-6, atol=1e-6) for n in FEATURES)
    return {"minutes": len(rows), "variables": len(FEATURES), "identical_to_batch_calculation": same,
            "largest_difference": max(differences.values())}


def delta(args):
    import pandas as pd
    day = pd.Timestamp(args.day, tz="UTC")
    root, since = Path(args.lakehouse), day.timestamp()

    def on_day(table, column, columns=None, limit_files=False):
        frame = read(root / table, columns, since if limit_files else 0)
        frame[column] = pd.to_datetime(frame[column], utc=True)
        return frame[(frame[column] >= day) & (frame[column] < day + pd.Timedelta("1D"))]

    keys = ["symbol", "trade_id"]
    silver = on_day("silver/binance_trades_realtime_v3", "trade_timestamp_utc",
                    [*keys, "trade_timestamp_utc", "source"], True)
    bronze = on_day("bronze/binance_trades_realtime_v3", "trade_timestamp_utc",
                    [*keys, "trade_timestamp_utc", "is_valid_trade"], True)
    candles = on_day("gold/binance_candles_1m_v3", "open_time")
    candles = candles[candles.data_origin == "live_stream"]
    quarantine = on_day("gold/binance_candles_1m_v3_quarantine", "open_time")
    scores = on_day("gold/binance_anomaly_scores_v3", "open_time")
    alerts = on_day("gold/binance_anomaly_alerts_v3", "open_time")
    report = {
        "checked_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"), "day_utc": args.day,
        "bronze_trades": len(bronze), "bronze_invalid": int((~bronze.is_valid_trade).sum()),
        "silver_trades": len(silver), "silver_duplicates": int(silver.duplicated(keys).sum()),
        "silver_by_source": {k: int(v) for k, v in silver.source.value_counts().items()},
        "quarantined_partial_minutes": len(quarantine),
        "scores": len(scores), "score_duplicates": int(scores.duplicated(["symbol", "open_time"]).sum()),
        "alerts": len(alerts), "markets": {}}
    for symbol, group in candles.sort_values("open_time").groupby("symbol"):
        steps = group.open_time.diff()
        gaps = [{"after": str(group.open_time.shift()[i]), "before": str(group.open_time[i])}
                for i in steps[steps > pd.Timedelta("1min")].index]
        official = official_klines(symbol, int(group.open_time.min().timestamp() * 1000),
                                   int(group.open_time.max().timestamp() * 1000))
        identical = sum(same_candle(c, official[int(c.open_time.timestamp() * 1000)])
                        for c in group.itertuples() if int(c.open_time.timestamp() * 1000) in official)
        report["markets"][symbol] = {
            "candles": len(group), "first": str(group.open_time.min()), "last": str(group.open_time.max()),
            "duplicates": int(group.duplicated("open_time").sum()), "gaps": gaps,
            "trades_in_candles": int(group.trade_count.sum()),
            "identical_to_official_binance_klines": identical}
    features = on_day("gold/binance_features_1m_v3", "open_time")
    predictions = on_day("gold/binance_volatility_forecast_ledger_return-1pct-v2", "open_time")
    due = pd.to_datetime(predictions.outcome_due_at, utc=True)
    keyed = predictions.merge(features[["symbol", "open_time"]], on=["symbol", "open_time"])
    report["features_21"] = {s: feature_parity(features, s) for s in ("BTCUSDT", "ETHUSDT")}
    report["risk_predictions"] = {
        "rows": len(predictions), "duplicates": int(predictions.duplicated(["symbol", "open_time"]).sum()),
        "issued_before_the_outcome": int((pd.to_datetime(predictions.recorded_at_utc, utc=True) < due).sum()),
        "with_their_21_variables": len(keyed), "predicted_high": int(predictions.predict_high_volatility.sum()),
        "target_kinds": sorted(predictions.target_kind.unique()), "models": sorted(predictions.model_uid.unique())}
    report["scores_by_model_version"] = {str(k): int(v) for k, v in
                                         scores.model_version.fillna("17 variables").value_counts().items()}
    fields = ["alert_id", "symbol", "open_time", "close", "trade_count", "alert_sources", "alert_severity",
              "rule_score", "iforest_score", "kmeans_distance_score", "data_origin"]
    report["alert_rows"] = json.loads(alerts.sort_values(["open_time", "symbol"])[
        [f for f in fields if f in alerts]].to_json(orient="records", date_format="iso"))
    passed = (len(silver) > 0 and not report["bronze_invalid"] and not report["silver_duplicates"]
              and not report["score_duplicates"] and set(report["markets"]) == {"BTCUSDT", "ETHUSDT"}
              and all(m["candles"] == m["identical_to_official_binance_klines"] and not m["duplicates"]
                      for m in report["markets"].values())
              and all(f["identical_to_batch_calculation"] and not features.duplicated(["symbol", "open_time"]).any()
                      for f in report["features_21"].values())
              and len(keyed) == len(predictions) > 0 and not report["risk_predictions"]["duplicates"]
              and report["risk_predictions"]["target_kinds"] == ["return-1pct"])
    report["delta_checks_passed"] = bool(passed)
    return report


def kafka(args):
    from confluent_kafka import Consumer, TopicPartition
    report = json.loads(Path(args.output).read_text(encoding="utf-8"))
    consumer = Consumer({"bootstrap.servers": args.bootstrap_servers, "group.id": "live-evidence-reader",
                         "enable.auto.commit": False, "enable.partition.eof": True})
    partitions = sorted(consumer.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions)
    consumer.assign([TopicPartition(TOPIC, p, 0) for p in partitions])
    messages, finished = [], 0
    while finished < len(partitions):
        message = consumer.poll(10)
        if message is None:
            raise TimeoutError("Kafka did not answer")
        if message.error():
            finished += 1
            continue
        published = datetime.fromtimestamp(message.timestamp()[1] / 1000, timezone.utc)
        messages.append({"partition": message.partition(), "offset": message.offset(),
                         "published_at_utc": published.isoformat(timespec="milliseconds"),
                         "key": message.key().decode(), "value": json.loads(message.value())})
    consumer.close()
    saved = {row["alert_id"] for row in report["alert_rows"]}
    report["kafka_messages"] = sorted(messages, key=lambda m: m["published_at_utc"])
    report["every_alert_found_in_kafka"] = saved <= {m["key"] for m in messages}
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("step", choices=("delta", "kafka"))
    parser.add_argument("--output", required=True)
    parser.add_argument("--day", default=datetime.now(timezone.utc).strftime("%Y-%m-%d"))
    parser.add_argument("--lakehouse", default="/home/jovyan/lakehouse")
    parser.add_argument("--bootstrap-servers", default="127.0.0.1:9092")
    args = parser.parse_args()
    report = delta(args) if args.step == "delta" else kafka(args)
    Path(args.output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    ok = report["delta_checks_passed"] and report.get("every_alert_found_in_kafka", True)
    print("LIVE_STREAM_VERIFICATION", args.step.upper(), "PASSED" if ok else "FAILED")
    raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    main()
