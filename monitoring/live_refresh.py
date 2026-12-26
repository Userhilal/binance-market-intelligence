#!/usr/bin/env python3
"""Refresh the dashboard snapshot and model monitoring from one warm Spark session.

The stream itself writes scores and risk forecasts. Starting a new JVM for every
export took minutes, so this session stays open and exports each new commit.
"""
import argparse
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from monitoring import export_snapshot, model_monitor


def table_version(path):
    """Last committed Delta version, read from the log file names without a Spark job."""
    return max((int(f.stem) for f in (Path(path) / "_delta_log").glob("*.json") if f.stem.isdigit()), default=-1)


def wait_for_new_data(paths, seen, max_wait, poll=1.0):
    """Return as soon as one table has a new commit, or after max_wait seconds."""
    end = time.monotonic() + max_wait
    while time.monotonic() < end and [table_version(path) for path in paths] == seen:
        time.sleep(poll)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--candles", required=True)
    p.add_argument("--scores", required=True)
    p.add_argument("--alerts", required=True)
    p.add_argument("--metrics", required=True)
    p.add_argument("--forecast-path", required=True, help="Ledger of forecasts written by the stream")
    p.add_argument("--features", required=True)
    p.add_argument("--silver", required=True)
    p.add_argument("--drift-reference", type=Path, required=True)
    p.add_argument("--monitoring-output", type=Path, required=True)
    p.add_argument("--monitoring-history", required=True)
    p.add_argument("--monitoring-minutes", type=float, default=15)
    p.add_argument("--holdout-predictions", required=True)
    p.add_argument("--convergence-audit", required=True)
    p.add_argument("--output", required=True)
    p.add_argument("--pause-seconds", type=int, default=30,
                   help="Longest wait between refreshes; a new candle or score starts one immediately.")
    p.add_argument("--run-minutes", type=float, default=360, help="Exit normally after this duration.")
    args = p.parse_args()

    monitor_args = argparse.Namespace(
        features=args.features, scores=args.scores, predictions=args.forecast_path, candles=args.candles,
        silver=args.silver, reference=args.drift_reference, output=args.monitoring_output,
        history=args.monitoring_history,
        websocket_quarantine=Path(__file__).resolve().parents[1] / "data/bronze/quarantine/websocket.jsonl")
    export_args = export_snapshot.parse_args([
        "--candles", args.candles, "--scores", args.scores, "--alerts", args.alerts,
        "--holdout-predictions", args.holdout_predictions, "--forward-predictions", args.forecast_path,
        "--metrics", args.metrics, "--convergence-audit", args.convergence_audit, "--output", args.output])
    spark = (SparkSession.builder.appName("BinanceLiveRefresh")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    watched = (args.candles, args.scores, args.forecast_path)
    tables, next_check = {}, 0.0
    end = time.monotonic() + args.run_minutes * 60
    try:
        while time.monotonic() < end:
            started = time.monotonic()
            # Read before the work, so a commit made meanwhile triggers the next cycle.
            seen = [table_version(path) for path in watched]
            export_snapshot.write_snapshot(spark, export_args, tables)
            if started >= next_check:
                model_monitor.publish(spark, monitor_args)
                next_check = started + args.monitoring_minutes * 60
            spark.catalog.clearCache()
            print(f"BINANCE_LIVE_REFRESH {datetime.now(timezone.utc):%H:%M:%S} "
                  f"{time.monotonic() - started:.1f}s", flush=True)
            wait_for_new_data(watched, seen, args.pause_seconds)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
