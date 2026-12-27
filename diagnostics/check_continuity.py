"""Prove that nothing was lost or duplicated during the live collection.

Binance numbers the trades of a market one by one, so Silver must hold every number
between its first and its last one, once. Each rebuilt candle must then equal the
official one. Read only, without Spark. Run it in the Spark container:
  python diagnostics/check_continuity.py --output .delivery/evidence/continuity.json
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from diagnostics.check_live_tables import SYMBOLS, read
from tests.verify_live_stream import official_klines

LAKE = Path("/home/jovyan/lakehouse")
PAIRS = dict(open=1, high=2, low=3, close=4, base_volume=5, trade_count=8, taker_buy_base_asset_volume=9)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    silver = read(LAKE / "silver/binance_trades_realtime_v3", ["symbol", "trade_id", "trade_timestamp_utc", "source"])
    candles = read(LAKE / "gold/binance_candles_1m_v3", ["symbol", "open_time", "data_origin", *PAIRS])
    silver["symbol"], candles["symbol"] = silver.symbol.astype(str), candles.symbol.astype(str)
    report = dict(checked_at_utc=datetime.now(timezone.utc).isoformat(), markets={})
    for symbol in sorted(SYMBOLS):
        part = silver[silver.symbol == symbol].sort_values("trade_id")
        ids = part.trade_id.to_numpy("int64")
        jump = np.flatnonzero(np.diff(ids) > 1)
        times = part.trade_timestamp_utc.to_numpy()
        gaps = [dict(after=str(times[i]), before=str(times[i + 1]), missing=int(ids[i + 1] - ids[i] - 1)) for i in jump]
        live = candles[(candles.symbol == symbol) & (candles.data_origin.astype(str) == "live_stream")].sort_values("open_time")
        opened = pd.to_datetime(live.open_time, utc=True)
        epoch = [int(t.timestamp() * 1000) for t in opened]
        official = official_klines(symbol, epoch[0], epoch[-1]) if epoch else {}
        different = []
        for moment, row in zip(epoch, live.to_dict("records")):
            wanted = official.get(moment)
            wrong = ["absent"] if wanted is None else [
                f for f, i in PAIRS.items() if abs(float(row[f]) - float(wanted[i])) > 1e-9 * max(1.0, abs(float(wanted[i])))]
            if wrong:
                different.append(dict(minute=datetime.fromtimestamp(moment / 1000, timezone.utc).isoformat(), fields=wrong))
        absent = sorted(set(range(epoch[0], epoch[-1] + 60000, 60000)) - set(epoch)) if epoch else []
        report["markets"][symbol] = dict(
            trades=len(ids), first_trade_utc=str(times[0]), last_trade_utc=str(times[-1]),
            by_source={str(k): int(v) for k, v in part.source.astype(str).value_counts().items()},
            duplicates=int(len(ids) - len(np.unique(ids))), missing_trades=int(sum(g["missing"] for g in gaps)), gaps=gaps[:20],
            live_candles=len(epoch), candles_different_from_binance=different[:20], different_count=len(different),
            minutes_without_live_candle=[datetime.fromtimestamp(m / 1000, timezone.utc).isoformat() for m in absent][:60],
            minutes_without_live_candle_count=len(absent))
    report["passed"] = all(m["duplicates"] == m["missing_trades"] == m["different_count"] == m["minutes_without_live_candle_count"] == 0
                           for m in report["markets"].values())
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=1))
    print("CONTINUITY_" + ("PASSED" if report["passed"] else "FAILED"))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
