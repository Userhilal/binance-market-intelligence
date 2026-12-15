#!/usr/bin/env python3
"""Compare real trade-derived Gold candles with official Binance Spot klines."""
import argparse
import csv
import hashlib
import io
import json
import math
import zipfile
from collections import Counter
from datetime import date, datetime, time, timezone
from pathlib import Path

SYMBOLS = ("BTCUSDT", "ETHUSDT")
FIELDS = ("open", "high", "low", "close", "base_volume", "quote_volume", "trade_count", "taker_buy_ratio")


def official_rows(archive: Path):
    checksum = archive.with_name(archive.name + ".CHECKSUM")
    expected_hash = checksum.read_text(encoding="utf-8").split()[0].lower()
    with archive.open("rb") as handle:
        if hashlib.file_digest(handle, "sha256").hexdigest() != expected_hash:
            raise ValueError(f"Checksum mismatch: {archive.name}")
    with zipfile.ZipFile(archive) as source:
        names = [name for name in source.namelist() if name.endswith(".csv")]
        if len(names) != 1:
            raise ValueError(f"Expected exactly one market CSV in {archive.name}")
        with source.open(names[0]) as file:
            for line in csv.reader(io.TextIOWrapper(file, encoding="utf-8")):
                if not line[0].isdigit():
                    continue
                timestamp = int(line[0])
                if timestamp >= 10**15:
                    timestamp //= 1_000
                volume = float(line[5])
                yield timestamp // 1_000, (float(line[1]), float(line[2]), float(line[3]), float(line[4]),
                    volume, float(line[7]), int(line[8]), float(line[9]) / volume if volume > 0 else None)


def reference_day(directory: Path, day: date, monthly: bool, symbol: str):
    month = day.strftime("%Y-%m")
    archive = (directory / month / symbol / f"{symbol}-1m-{month}.zip"
               if monthly else directory / f"{symbol}-1m-{day.isoformat()}.zip")
    start = int(datetime.combine(day, time.min, timezone.utc).timestamp())
    result = {}
    for ts, values in official_rows(archive):
        if start <= ts < start + 86_400:
            if ts in result or ts % 60:
                raise ValueError(f"Duplicate or unaligned Binance minute: {symbol} {ts}")
            result[ts] = values
    if not result:
        raise ValueError(f"No observations for {day} in {archive.name}")
    return result


def main():
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-candles-path", required=True)
    parser.add_argument("--archive-dir", type=Path, required=True)
    parser.add_argument("--date", type=date.fromisoformat, required=True, help="UTC date: YYYY-MM-DD")
    parser.add_argument("--monthly", action="store_true", help="Read the local YYYY-MM/SYMBOL/ monthly archives")
    parser.add_argument("--min-matched-per-symbol", type=int, default=60)
    args = parser.parse_args()
    if not 1 <= args.min_matched_per_symbol <= 1440:
        parser.error("min-matched-per-symbol must be 1 to 1440")
    expected = {s: reference_day(args.archive_dir, args.date, args.monthly, s) for s in SYMBOLS}
    start = min(min(items) for items in expected.values())
    end = max(max(items) for items in expected.values())
    spark = (SparkSession.builder.appName("CompareBinanceGoldCandles")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        rows = (spark.read.format("delta").load(args.gold_candles_path)
            .filter(F.col("data_origin").isin("live_stream", "historical_replay"))
            .select("symbol", F.col("open_time").cast("long").alias("timestamp"), "data_origin", *FIELDS)
            .where(F.col("timestamp").between(start, end)).collect())
        matched = Counter()
        mismatches = Counter()
        max_deltas = {field: 0.0 for field in FIELDS}
        origins = set()
        seen = set()
        for row in rows:
            key = row.symbol, row.timestamp
            if key in seen:
                raise AssertionError(f"Duplicate Gold candle: {key}")
            seen.add(key)
            official = expected.get(row.symbol, {}).get(row.timestamp)
            if official is None:
                raise AssertionError(f"No exchange reference for Gold candle {key}")
            matched[row.symbol] += 1
            origins.add(row.data_origin)
            for field, reference in zip(FIELDS, official, strict=True):
                actual = row[field]
                if actual is None or reference is None:
                    if actual != reference:
                        mismatches[field] += 1
                    continue
                delta = abs(actual - reference)
                max_deltas[field] = max(max_deltas[field], delta)
                same = actual == reference if field == "trade_count" else math.isclose(
                    actual, reference, rel_tol=1e-10, abs_tol=1e-8 if field == "quote_volume" else 1e-10)
                if not same:
                    mismatches[field] += 1
        report = {"date_utc": args.date.isoformat(), "matched": {s: matched[s] for s in SYMBOLS},
                  "max_absolute_difference": max_deltas, "mismatches": dict(mismatches),
                  "data_origins": sorted(origins)}
        print(json.dumps(report, indent=2))
        if mismatches or any(matched[s] < args.min_matched_per_symbol for s in SYMBOLS):
            raise AssertionError("Insufficient matched candles or differences beyond the declared tolerance.")
        print("BINANCE_EXCHANGE_CANDLE_PARITY_PASSED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
