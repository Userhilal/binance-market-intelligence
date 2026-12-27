"""Check the live Bronze, Silver and Gold tables without Spark.

Same rules as streaming/spark/04_verify_phase6_pipeline.py (except its Kafka and
REST comparisons), for a computer that cannot run a second Spark job beside the
collection. It only reads: Delta log, then the Parquet files of one version.
"""
from __future__ import annotations

import json
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import unquote

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from streaming.common.phase6_contract import ML_FEATURES
from streaming.common.trade_event import LIVE_SOURCES

SYMBOLS = {"BTCUSDT", "ETHUSDT"}


def live_files(table: Path) -> tuple[int, dict[str, dict]]:
    """Return the current version and its files: path -> partition values."""
    log, files, start = table / "_delta_log", {}, -1
    pointer = log / "_last_checkpoint"
    if pointer.exists():
        start = json.loads(pointer.read_text())["version"]
        single = log / f"{start:020d}.checkpoint.parquet"
        if not single.exists():
            raise RuntimeError(f"{table.name}: unsupported checkpoint layout")
        for add in pq.read_table(single, columns=["add"])["add"].to_pylist():
            if add and add.get("path"):
                if add.get("deletionVector"):
                    raise RuntimeError(f"{table.name}: deletion vectors are not supported")
                files[add["path"]] = dict(add.get("partitionValues") or {})
    version = start
    while (entry := log / f"{version + 1:020d}.json").exists():
        version += 1
        for line in entry.read_text(encoding="utf-8").splitlines():
            action = json.loads(line)
            if "remove" in action:
                files.pop(action["remove"]["path"], None)
            if "add" in action:
                if action["add"].get("deletionVector"):
                    raise RuntimeError(f"{table.name}: deletion vectors are not supported")
                files[action["add"]["path"]] = action["add"].get("partitionValues") or {}
    if version < 0:
        raise RuntimeError(f"{table}: no Delta log")
    return version, files


def read(table: Path, columns: list[str]) -> pd.DataFrame:
    version, files = live_files(table)

    def load(item: tuple[str, dict]) -> pa.Table:
        path, partition = item
        parquet = pq.ParquetFile(table / unquote(path))
        present = [c for c in columns if c in parquet.schema_arrow.names]
        part = parquet.read(columns=present, use_threads=False)
        for name in columns:
            if name not in present:
                value = partition.get(name)
                part = part.append_column(name, pa.array([value] * len(part), pa.string() if value else pa.null()))
        # Compact types: decimals and repeated strings would fill the memory.
        for name in columns:
            kind = part.schema.field(name).type
            if pa.types.is_decimal(kind):
                part = part.set_column(part.schema.get_field_index(name), name, part[name].cast(pa.float64()))
            elif pa.types.is_string(kind) and name in ("symbol", "source", "data_origin", "model_version"):
                part = part.set_column(part.schema.get_field_index(name), name, part[name].dictionary_encode())
        return part.select(columns)

    # Streaming leaves thousands of small files: overlap the disk waits.
    with ThreadPoolExecutor(8) as pool:
        parts = list(pool.map(load, files.items()))
    whole = pa.concat_tables(parts, promote_options="permissive").unify_dictionaries()
    del parts
    frame = whole.to_pandas(split_blocks=True, self_destruct=True)
    del whole
    print(f"{table.name}: version {version}, {len(files)} files, {len(frame):,} rows", flush=True)
    return frame


def trade_keys(frame: pd.DataFrame) -> np.ndarray:
    """One integer per (market, trade id)."""
    return frame.trade_id.to_numpy("int64") * 2 + (frame.symbol.astype(str) == "ETHUSDT").to_numpy()


def main(lake: Path) -> None:
    failures = []

    def check(label: str, bad: int) -> None:
        print(f"  {'PASS' if bad == 0 else 'FAIL'}  {label}: {bad}")
        if bad:
            failures.append(label)

    bronze = read(lake / "bronze/binance_trades_realtime_v3", ["symbol", "trade_id", "is_valid_trade"])
    bronze_ids = np.unique(trade_keys(bronze[bronze.is_valid_trade.fillna(False).astype(bool)]))
    print(f"  valid {int(bronze.is_valid_trade.sum()):,}, distinct valid trades {len(bronze_ids):,}")

    del bronze
    silver = read(lake / "silver/binance_trades_realtime_v3",
                  ["symbol", "trade_id", "trade_timestamp_utc", "price_decimal", "quantity_decimal",
                   "quote_quantity_decimal", "is_valid_trade", "source"])
    check("Silver duplicate trades", len(silver) - len(np.unique(trade_keys(silver))))
    positive = np.logical_and.reduce([silver[c].to_numpy("float64") > 0
                                      for c in ("price_decimal", "quantity_decimal", "quote_quantity_decimal")])
    valid = (positive & silver.source.isin(LIVE_SOURCES) & silver.is_valid_trade.fillna(False).astype(bool)
             & silver.trade_timestamp_utc.notna())
    check("Silver rejected or mislabelled trades", int((~valid).sum()))
    silver_ids = trade_keys(silver)
    print(f"  trades present in only one of the two layers: {len(np.setxor1d(bronze_ids, silver_ids)):,}")
    del bronze_ids, silver, silver_ids, valid, positive

    keys = ["symbol", "open_time", "data_origin"]
    alerts = read(lake / "gold/binance_anomaly_alerts_v3", [*keys, "alert_id"]).astype({c: str for c in (*keys, "alert_id")})
    scores = read(lake / "gold/binance_anomaly_scores_v3",
                  [*keys, "alert_id", "model_version", "anomaly_alert", "iforest_alert", "kmeans_alert", "rule_alert",
                   "iforest_score", "kmeans_distance_score", *ML_FEATURES])
    candles = read(lake / "gold/binance_candles_1m_v3", keys).astype({c: str for c in keys})
    check("Gold duplicate candles", int(candles.duplicated(["symbol", "open_time"]).sum()))
    check("Gold duplicate scores", int(scores.duplicated(["symbol", "open_time"]).sum()))
    check("markets missing from the scores", len(SYMBOLS - set(scores.symbol.astype(str))))
    flags = (scores[["iforest_alert", "kmeans_alert", "rule_alert"]].astype(float) == 1).any(axis=1)
    check("scores whose alert flag is not the union of detectors", int((flags != scores.anomaly_alert.astype(bool)).sum()))
    current = scores[scores.model_version.notna()]
    numbers = current[[*ML_FEATURES, "iforest_score", "kmeans_distance_score"]].astype(float)
    check(f"non-finite inputs in the {len(current)} scores of the 21-variable models",
          int((~np.isfinite(numbers.to_numpy())).any(axis=1).sum()))
    scores = scores.astype({c: str for c in (*keys, "alert_id")})
    known = set(candles[keys].itertuples(index=False, name=None))
    check("scores without their source candle", sum(k not in known for k in scores[keys].itertuples(index=False, name=None)))
    expected = set(scores.loc[scores.anomaly_alert.astype(bool), [*keys, "alert_id"]].itertuples(index=False, name=None))
    check("alerts different from the detector hits",
          len(expected ^ set(alerts[[*keys, "alert_id"]].itertuples(index=False, name=None))))
    if failures:
        raise SystemExit(f"LIVE_TABLES_CHECK_FAILED: {failures}")
    print("LIVE_TABLES_CHECK_PASSED")


if __name__ == "__main__":
    main(Path(sys.argv[1] if len(sys.argv) > 1 else "/home/jovyan/lakehouse"))
