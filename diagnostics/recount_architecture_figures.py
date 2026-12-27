"""Recompute, from the 24 official archives alone, the figures printed on the architecture diagram.

Independent from Spark: it reads the ZIP files published by Binance and shares no
code with the pipeline, except the published list of variables.
"""
import hashlib
import io
import json
import sys
import zipfile
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from machine_learning.features.contract import FEATURES  # noqa: E402

RAW = ROOT / "data/raw/binance/spot/klines/1m/monthly"


def candles(symbol):
    frames = []
    for path in sorted(RAW.glob(f"*/{symbol}/*.zip")):
        digest = path.with_name(path.name + ".CHECKSUM").read_text().split()[0]
        if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            raise SystemExit(f"Checksum mismatch: {path}")
        with zipfile.ZipFile(path) as archive:
            frames.append(pd.read_csv(io.BytesIO(archive.read(archive.namelist()[0])), header=None))
    frame = pd.concat(frames, ignore_index=True)
    return len(frames), frame


def main():
    report = {"archives_with_valid_sha256": 0, "candles": 0, "duplicates": 0, "invalid_prices": 0,
              "missing_minutes": 0, "warmup_rows_without_60_past_returns": 0, "variables": len(FEATURES), "period_utc": {}}
    for symbol in ("BTCUSDT", "ETHUSDT"):
        files, frame = candles(symbol)
        time = frame[0].to_numpy()
        opened, high, low, close = (frame[i].to_numpy() for i in (1, 2, 3, 4))
        report["archives_with_valid_sha256"] += files
        report["candles"] += len(frame)
        report["duplicates"] += int(frame[0].duplicated().sum())
        report["missing_minutes"] += int((np.diff(np.sort(time)) != 60_000_000).sum())
        report["invalid_prices"] += int((~((low > 0) & (low <= np.minimum(opened, close)) & (high >= np.maximum(opened, close)))).sum())
        returns = pd.Series(close).pct_change()
        complete = returns.notna().shift(1).rolling(60).sum() == 60
        report["warmup_rows_without_60_past_returns"] += int((~complete).sum())
        report["period_utc"][symbol] = [str(pd.Timestamp(int(time.min()), unit="us")), str(pd.Timestamp(int(time.max()), unit="us"))]
        future = np.abs(close[5:] / close[:-5] - 1)
        report.setdefault("moves_of_at_least_1pct_in_5_min", {})[symbol] = int((future >= 0.01).sum())
    report["minutes_in_2024_for_two_markets"] = 366 * 1440 * 2
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
