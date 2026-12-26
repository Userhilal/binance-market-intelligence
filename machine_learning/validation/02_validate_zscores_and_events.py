#!/usr/bin/env python3
"""Phase 4: audit engineered Z-scores and independently verify real events."""

from __future__ import annotations

import csv
import json
import math
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = ROOT / "config" / "anomaly_detection.json"
MINUTE_US = 60_000_000
EVENTS = [
    {"label": "BTCUSDT 2026-01-24 13:59 UTC", "symbol": "BTCUSDT",
     "timestamp": "2026-01-24 13:59"},
    {"label": "BTCUSDT 2026-01-11 08:56 UTC", "symbol": "BTCUSDT",
     "timestamp": "2026-01-11 08:56"},
]
Z_COLUMNS = [
    "return_zscore_5m", "return_zscore_15m", "return_zscore_60m",
    "volume_zscore_5m", "volume_zscore_15m", "volume_zscore_60m",
    "trades_zscore_5m", "trades_zscore_15m", "trades_zscore_60m",
]


def load_config():
    with CONFIG_PATH.open(encoding="utf-8") as handle:
        return json.load(handle)


def epoch_us(timestamp_text: str) -> int:
    value = datetime.strptime(timestamp_text, "%Y-%m-%d %H:%M")
    value = value.replace(tzinfo=timezone.utc)
    return int(value.timestamp() * 1_000_000)


def write_csv(path: Path, rows: list[dict], fieldnames: list[str] | None = None):
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows and not fieldnames:
        return
    names = fieldnames or list(rows[0].keys())
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=names)
        writer.writeheader()
        writer.writerows(rows)


def json_safe(value):
    """Convert Spark/Python values into strict JSON-compatible values."""
    # Spark Row.asDict() can contain datetime values (for example open_time).
    # JSON has no native datetime type, so serialize timestamps as ISO 8601.
    if isinstance(value, (datetime, date)):
        return value.isoformat()

    # Decimal values may be returned by Spark numeric columns.
    if isinstance(value, Decimal):
        number = float(value)
        return number if math.isfinite(number) else None

    if isinstance(value, dict):
        return {str(k): json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(v) for v in value]

    # Convert NumPy scalar types (int64, float64, bool_, etc.).
    if hasattr(value, "item"):
        return json_safe(value.item())

    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


def compare(stored, recomputed, rel_tol=1e-6, abs_tol=1e-12):
    if stored is None or recomputed is None:
        return stored is None and recomputed is None
    try:
        a, b = float(stored), float(recomputed)
    except (TypeError, ValueError):
        return stored == recomputed
    if not math.isfinite(a) or not math.isfinite(b):
        return a == b
    return math.isclose(a, b, rel_tol=rel_tol, abs_tol=abs_tol)


def verify_event(df, event):
    event_us = epoch_us(event["timestamp"])
    # 61 prior candles are needed to recompute the first of the previous
    # 60 log returns; three later candles are shown for market context.
    start_us = event_us - 61 * MINUTE_US
    end_us = event_us + 3 * MINUTE_US

    history = df.filter(
        (F.col("symbol") == event["symbol"])
        & F.col("open_time_us").between(start_us, end_us)
    )

    timestamp_rows = [
        int(row["open_time_us"])
        for row in history.select("open_time_us")
        .orderBy("open_time_us").collect()
    ]
    expected_rows = 65
    continuous = (
        len(timestamp_rows) == expected_rows
        and all(
            timestamp_rows[i] - timestamp_rows[i - 1] == MINUTE_US
            for i in range(1, len(timestamp_rows))
        )
    )

    order = Window.partitionBy("symbol").orderBy("open_time_us")
    history = (
        history
        .withColumn("_previous_close", F.lag("close", 1).over(order))
        .withColumn(
            "_recomputed_log_return",
            F.when(
                F.col("_previous_close") > 0,
                F.log(F.col("close") / F.col("_previous_close")),
            ),
        )
    )

    for minutes in (5, 15, 60):
        rolling = (
            Window.partitionBy("symbol")
            .orderBy("open_time_us")
            .rowsBetween(-minutes, -1)
        )
        ret_count = F.count("_recomputed_log_return").over(rolling)
        ret_mean = F.avg("_recomputed_log_return").over(rolling)
        ret_std = F.stddev_samp("_recomputed_log_return").over(rolling)
        # Same floor as the shared contract for the two short windows.
        divisor = F.greatest(ret_std, F.lit(1e-6)) if minutes < 60 else ret_std
        vol_count = F.count("base_volume").over(rolling)
        vol_mean = F.avg("base_volume").over(rolling)
        vol_std = F.stddev_samp("base_volume").over(rolling)
        trade_count = F.count("trade_count").over(rolling)
        trade_mean = F.avg("trade_count").over(rolling)
        trade_std = F.stddev_samp("trade_count").over(rolling)

        history = (
            history
            .withColumn(
                f"_recomputed_volatility_{minutes}m",
                F.when(ret_count == minutes, ret_std),
            )
            .withColumn(
                f"_recomputed_return_zscore_{minutes}m",
                F.when(
                    (ret_count == minutes) & (divisor > 0)
                    & F.col("_recomputed_log_return").isNotNull(),
                    (F.col("_recomputed_log_return") - ret_mean) / divisor,
                ),
            )
            .withColumn(
                f"_recomputed_volume_zscore_{minutes}m",
                F.when(
                    (vol_count == minutes) & (vol_std > 0),
                    (F.col("base_volume") - vol_mean) / vol_std,
                ),
            )
            .withColumn(
                f"_recomputed_trades_zscore_{minutes}m",
                F.when(
                    (trade_count == minutes) & (trade_std > 0),
                    (F.col("trade_count") - trade_mean) / trade_std,
                ),
            )
        )

    event_rows = history.filter(F.col("open_time_us") == event_us).collect()
    if len(event_rows) != 1:
        return {
            "event": event["label"],
            "history_rows": len(timestamp_rows),
            "continuous_history": continuous,
            "event_found": False,
            "comparison_pass": False,
        }

    row = event_rows[0].asDict()
    checks = {
        "log_return_1m": compare(
            row.get("log_return_1m"), row.get("_recomputed_log_return")
        )
    }
    for minutes in (5, 15, 60):
        pairs = [
            (f"volatility_{minutes}m", f"_recomputed_volatility_{minutes}m"),
            (f"return_zscore_{minutes}m", f"_recomputed_return_zscore_{minutes}m"),
            (f"volume_zscore_{minutes}m", f"_recomputed_volume_zscore_{minutes}m"),
            (f"trades_zscore_{minutes}m", f"_recomputed_trades_zscore_{minutes}m"),
        ]
        for stored_name, recomputed_name in pairs:
            checks[stored_name] = compare(
                row.get(stored_name), row.get(recomputed_name)
            )

    nearby = history.filter(
        F.col("open_time_us").between(
            event_us - 3 * MINUTE_US, event_us + 3 * MINUTE_US
        )
    ).select(
        "open_time", "open", "high", "low", "close",
        "base_volume", "trade_count", "taker_buy_ratio",
        "log_return_1m", "_recomputed_log_return",
        "return_zscore_60m", "volume_zscore_15m",
        "volume_zscore_60m", "trades_zscore_15m", "trades_zscore_60m",
    ).orderBy("open_time_us").collect()

    result = {
        "event": event["label"],
        "timestamp": event["timestamp"],
        "symbol": event["symbol"],
        "history_rows": len(timestamp_rows),
        "expected_history_rows": expected_rows,
        "continuous_history": continuous,
        "event_found": True,
        "open": row.get("open"),
        "high": row.get("high"),
        "low": row.get("low"),
        "close": row.get("close"),
        "base_volume": row.get("base_volume"),
        "quote_volume": row.get("quote_volume"),
        "trade_count": row.get("trade_count"),
        "taker_buy_ratio": row.get("taker_buy_ratio"),
        "stored_log_return_1m": row.get("log_return_1m"),
        "recomputed_log_return_1m": row.get("_recomputed_log_return"),
        "stored_zscores": {
            f"{name}": row.get(name) for name in Z_COLUMNS
        },
        "recomputed_zscores": {
            f"return_zscore_{m}m": row.get(f"_recomputed_return_zscore_{m}m")
            for m in (5, 15, 60)
        } | {
            f"volume_zscore_{m}m": row.get(f"_recomputed_volume_zscore_{m}m")
            for m in (5, 15, 60)
        } | {
            f"trades_zscore_{m}m": row.get(f"_recomputed_trades_zscore_{m}m")
            for m in (5, 15, 60)
        },
        "checks": checks,
        "comparison_pass": all(checks.values()),
        "nearby_candles": [item.asDict() for item in nearby],
    }
    return result


def main():
    config = load_config()
    report_dir = ROOT / config["report_dir"]
    report_dir.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("BinancePhase4ZScoreAndEventValidation")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print("=" * 72)
        print("PHASE 4 — Z-SCORE AND EXTREME EVENT VALIDATION")
        print("=" * 72)

        df = spark.read.format("delta").load(config["feature_delta_path"])
        required = {
            "symbol", "open_time_us", "open_time", "close", "base_volume",
            "quote_volume", "trade_count", "taker_buy_ratio", "log_return_1m",
            *Z_COLUMNS,
            "volatility_5m", "volatility_15m", "volatility_60m",
        }
        missing = sorted(required - set(df.columns))
        if missing:
            raise RuntimeError("Missing Delta columns: " + ", ".join(missing))

        total_rows = df.count()
        symbol_rows = []
        zscore_rows = []
        low_std_floor = float(config["low_std_floor_decimal"])

        for symbol in config["symbols"]:
            subset = df.filter(F.col("symbol") == symbol)
            count = subset.count()
            symbol_rows.append({"symbol": symbol, "row_count": count})

            for column in Z_COLUMNS:
                numeric = F.col(column).cast("double")
                stats = subset.agg(
                    F.count(F.when(numeric.isNull(), 1)).alias("null_count"),
                    F.sum(F.when(F.isnan(numeric), 1).otherwise(0)).alias("nan_count"),
                    F.sum(
                        F.when(numeric.isin(float("inf"), float("-inf")), 1)
                        .otherwise(0)
                    ).alias("infinite_count"),
                    F.min(numeric).alias("minimum"),
                    F.max(numeric).alias("maximum"),
                    F.avg(numeric).alias("mean"),
                ).first().asDict()

                quantiles = subset.approxQuantile(
                    column, [0.50, 0.95, 0.99, 0.999], 0.001
                )
                window_minutes = int(column.rsplit("_", 1)[1][:-1])
                base_name = column.split("_zscore_")[0]
                volatility_column = f"volatility_{window_minutes}m"
                low_std_count = 0
                if base_name == "return":
                    low_std_count = subset.filter(
                        (F.col(volatility_column) < low_std_floor)
                        & F.col(column).isNotNull()
                    ).count()

                zscore_rows.append({
                    "symbol": symbol,
                    "feature": column,
                    "null_count": int(stats["null_count"] or 0),
                    "nan_count": int(stats["nan_count"] or 0),
                    "infinite_count": int(stats["infinite_count"] or 0),
                    "minimum": stats["minimum"],
                    "maximum": stats["maximum"],
                    "mean": stats["mean"],
                    "p50": quantiles[0] if len(quantiles) > 0 else None,
                    "p95": quantiles[1] if len(quantiles) > 1 else None,
                    "p99": quantiles[2] if len(quantiles) > 2 else None,
                    "p999": quantiles[3] if len(quantiles) > 3 else None,
                    "low_return_std_rows": low_std_count,
                    "low_std_floor_decimal": low_std_floor if base_name == "return" else None,
                })

        event_results = [verify_event(df, event) for event in EVENTS]
        write_csv(report_dir / "zscore_diagnostics.csv", zscore_rows)
        write_csv(
            report_dir / "event_verification.csv",
            [{
                "event": item.get("event"),
                "history_rows": item.get("history_rows"),
                "continuous_history": item.get("continuous_history"),
                "event_found": item.get("event_found"),
                "comparison_pass": item.get("comparison_pass"),
                "close": item.get("close"),
                "base_volume": item.get("base_volume"),
                "trade_count": item.get("trade_count"),
                "return_zscore_60m": item.get("stored_zscores", {}).get("return_zscore_60m"),
                "volume_zscore_15m": item.get("stored_zscores", {}).get("volume_zscore_15m"),
                "volume_zscore_60m": item.get("stored_zscores", {}).get("volume_zscore_60m"),
                "trades_zscore_15m": item.get("stored_zscores", {}).get("trades_zscore_15m"),
                "trades_zscore_60m": item.get("stored_zscores", {}).get("trades_zscore_60m"),
            } for item in event_results]
        )

        checks_pass = all(
            item.get("event_found") and item.get("continuous_history")
            and item.get("comparison_pass")
            for item in event_results
        )
        audit = {
            "phase": "Phase 4 — anomaly detection preparation",
            "dataset_path": config["feature_delta_path"],
            "total_rows": total_rows,
            "symbols": symbol_rows,
            "rolling_windows_minutes": config["rolling_windows_minutes"],
            "low_std_floor_decimal_diagnostic_only": low_std_floor,
            "short_window_return_zscore_policy": (
                "return_zscore_5m is excluded from the primary rule detector "
                "because event checks show the need to diagnose near-zero "
                "short-window return standard deviations."
            ),
            "event_checks_pass": checks_pass,
            "events": event_results,
            "ground_truth_note": (
                "The two event cases are manually selected case studies, "
                "not a labelled ground-truth dataset."
            ),
        }
        with (report_dir / "phase4_validation_audit.json").open(
            "w", encoding="utf-8"
        ) as handle:
            json.dump(json_safe(audit), handle, indent=2, allow_nan=False)

        print(f"Rows inspected: {total_rows:,}")
        print(f"Event checks: {'PASS' if checks_pass else 'CHECK'}")
        print(f"Reports: {report_dir}")
        print("PHASE4_VALIDATION_COMPLETED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
