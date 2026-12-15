"""Fetch a bounded interval of closed BTC/ETH candles from Binance Spot."""
import argparse
import json
import math
from datetime import datetime, timezone
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

API = "https://data-api.binance.vision/api/v3"
MINUTE = 60_000
SYMBOLS = ("BTCUSDT", "ETHUSDT")
DEST = Path(__file__).resolve().parents[2] / "data/raw/recovery.jsonl"


def parse_candle(symbol, row, expected_ms, end_exclusive):
    if (len(row) != 12 or row[0] != expected_ms or expected_ms % MINUTE
            or row[6] != expected_ms + MINUTE - 1 or row[6] >= end_exclusive):
        raise ValueError(f"Unexpected, incomplete or missing minute for {symbol} at {expected_ms}")
    o, h, low, close, volume, quote, buys = (float(row[i]) for i in (1, 2, 3, 4, 5, 7, 9))
    if (not all(math.isfinite(v) for v in (o, h, low, close, volume, quote, buys))
            or not 0 < low <= min(o, close) <= max(o, close) <= h
            or not 0 <= buys <= volume or quote < 0 or type(row[8]) is not int or row[8] < 0):
        raise ValueError(f"Invalid exchange candle for {symbol} at {expected_ms}")
    return dict(symbol=symbol, open_time=datetime.fromtimestamp(expected_ms / 1000, timezone.utc).isoformat(),
                open=o, high=h, low=low, close=close, base_volume=volume, quote_volume=quote,
                trade_count=row[8], taker_buy_base_asset_volume=buys,
                taker_buy_ratio=buys / volume if volume else None)


def get(client, endpoint, **params):
    response = client.get(f"{API}/{endpoint}", params=params, timeout=(10, 30))
    response.raise_for_status()
    return response.json()


def recover(client, minutes, destination):
    end = get(client, "time")["serverTime"] // MINUTE * MINUTE
    start = end - minutes * MINUTE
    observations = []
    for symbol in SYMBOLS:
        cursor = start
        while cursor < end:
            page = get(client, "klines", symbol=symbol, interval="1m", startTime=cursor,
                       endTime=end - 1, limit=min(1000, (end - cursor) // MINUTE))
            if not page:
                raise ValueError(f"Incomplete response for {symbol} at {cursor}")
            for row in page:
                observations.append(parse_candle(symbol, row, cursor, end))
                cursor += MINUTE
    destination.parent.mkdir(parents=True, exist_ok=True)
    pending = destination.with_suffix(".tmp")
    with pending.open("w", encoding="utf-8") as file:
        for record in observations:
            file.write(json.dumps(record, allow_nan=False) + "\n")
    pending.replace(destination)
    print("EXCHANGE_BACKFILL_VERIFIED", len(observations), observations[0]["open_time"], observations[-1]["open_time"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--minutes", type=int, default=1200)
    parser.add_argument("--output", type=Path, default=DEST)
    args = parser.parse_args()
    if not 1 <= args.minutes <= 1440 * 7:
        parser.error("Use a bounded window between one minute and one week.")
    with requests.Session() as session:
        session.mount("https://", HTTPAdapter(max_retries=Retry(
            total=3, backoff_factor=1, status_forcelist=[429, 500, 502, 503, 504])))
        recover(session, args.minutes, args.output)
