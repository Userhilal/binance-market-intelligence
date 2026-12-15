import csv
import json
import math
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

ROOT = Path("/home/jovyan/work")
DOCS = ROOT / "docs"
FE = DOCS / "feature_engineering"

EXPECTED_COLUMNS = [
    "open_time_us", "open", "high", "low", "close",
    "base_volume", "close_time_us", "quote_volume",
    "trade_count", "taker_buy_base_asset_volume",
    "taker_buy_quote_asset_volume", "symbol",
    "open_time", "close_time",
    "simple_return_1m", "log_return_1m",
    "abs_log_return", "volume_change_1m",
    "trades_change_1m", "taker_buy_ratio",
    "hour_utc", "hour_sin", "hour_cos",
    "volatility_5m", "return_zscore_5m",
    "volume_zscore_5m", "trades_zscore_5m",
    "volatility_15m", "return_zscore_15m",
    "volume_zscore_15m", "trades_zscore_15m",
    "volatility_60m", "return_zscore_60m",
    "volume_zscore_60m", "trades_zscore_60m"
]

RAW_NUMERIC = [
    "open", "high", "low", "close", "base_volume",
    "close_time_us", "quote_volume", "trade_count",
    "taker_buy_base_asset_volume",
    "taker_buy_quote_asset_volume"
]

MODEL_FEATURES = [
    "simple_return_1m", "log_return_1m",
    "abs_log_return", "volume_change_1m",
    "trades_change_1m", "taker_buy_ratio",
    "hour_utc", "hour_sin", "hour_cos",
    "volatility_5m", "return_zscore_5m",
    "volume_zscore_5m", "trades_zscore_5m",
    "volatility_15m", "return_zscore_15m",
    "volume_zscore_15m", "trades_zscore_15m",
    "volatility_60m", "return_zscore_60m",
    "volume_zscore_60m", "trades_zscore_60m"
]

EXPECTED_NULLS = {
    "open": 0, "high": 0, "low": 0, "close": 0,
    "base_volume": 0, "close_time_us": 0,
    "quote_volume": 0, "trade_count": 0,
    "taker_buy_base_asset_volume": 0,
    "taker_buy_quote_asset_volume": 0,
    "simple_return_1m": 2,
    "log_return_1m": 2,
    "abs_log_return": 2,
    "volume_change_1m": 2,
    "trades_change_1m": 2,
    "taker_buy_ratio": 0,
    "hour_utc": 0, "hour_sin": 0, "hour_cos": 0,
    "volatility_5m": 12,
    "return_zscore_5m": 158,
    "volume_zscore_5m": 10,
    "trades_zscore_5m": 10,
    "volatility_15m": 32,
    "return_zscore_15m": 32,
    "volume_zscore_15m": 30,
    "trades_zscore_15m": 30,
    "volatility_60m": 122,
    "return_zscore_60m": 122,
    "volume_zscore_60m": 120,
    "trades_zscore_60m": 120
}

EXPECTED_STABILITY = {
    ("BTCUSDT", 5): (6, 115),
    ("ETHUSDT", 5): (6, 31),
    ("BTCUSDT", 15): (16, 0),
    ("ETHUSDT", 15): (16, 0),
    ("BTCUSDT", 60): (61, 0),
    ("ETHUSDT", 60): (61, 0)
}

EXPECTED_EVENTS = {
    ("BTCUSDT", "2026-01-24 13:59:00", 5),
    ("BTCUSDT", "2026-08-16 09:34:00", 60),
    ("ETHUSDT", "2026-03-23 11:05:00", 15),
    ("ETHUSDT", "2026-09-04 12:30:00", 15)
}

checks = {}
details = {}

def check(name, condition, detail):
    checks[name] = bool(condition)
    details[name] = detail
    print(f"{name}: {'PASS' if condition else 'FAIL'}")

def read_json(path):
    if not path.exists():
        raise FileNotFoundError(f"Missing required report: {path}")
    return json.loads(path.read_text(encoding="utf-8"))

def main():
    print("\n========== PHASE 3 FINALIZATION ==========\n")

    # 1. PREVIOUS PHASES
    phase1 = read_json(DOCS / "official_source_verification.json")
    phase2 = read_json(DOCS / "profiling/phase2_validation.json")

    check(
        "phase1_official_checksums",
        phase1["archives"] == 24
        and phase1["passed"] == 24
        and all(x["status"] == "PASS" for x in phase1["results"]),
        "Official Binance SHA256: 24/24"
    )

    check(
        "phase2_validation",
        phase2["status"] == "PASS"
        and len(phase2["checks"]) == 10
        and all(phase2["checks"].values()),
        "Historical profiling and reconciliation: 10/10"
    )

    # 2. PHASE 3 INTEGRITY
    integrity = read_json(FE / "phase3_integrity_audit.json")

    check(
        "feature_schema",
        integrity["columns"] == EXPECTED_COLUMNS,
        f"Expected {len(EXPECTED_COLUMNS)} columns"
    )

    check(
        "numeric_feature_schema",
        integrity["numeric_columns"] == RAW_NUMERIC + [
            "simple_return_1m", "log_return_1m",
            "abs_log_return", "volume_change_1m",
            "trades_change_1m", "taker_buy_ratio",
            "hour_utc", "hour_sin", "hour_cos",
            "volatility_5m", "return_zscore_5m",
            "volume_zscore_5m", "trades_zscore_5m",
            "volatility_15m", "return_zscore_15m",
            "volume_zscore_15m", "trades_zscore_15m",
            "volatility_60m", "return_zscore_60m",
            "volume_zscore_60m", "trades_zscore_60m"
        ],
        "31 numeric columns"
    )

    metrics = integrity["feature_metrics"]

    check(
        "no_nan_or_infinity",
        all(
            int(v["nan"]) == 0 and int(v["infinity"]) == 0
            for v in metrics.values()
        ),
        "All numeric columns are finite"
    )

    check(
        "null_policy",
        all(
            int(metrics[c]["null"]) == n
            for c, n in EXPECTED_NULLS.items()
        ),
        "Observed null counts match the documented policy"
    )

    # 3. Z-SCORE STABILITY
    with (FE / "zscore_stability_audit.csv").open(
        encoding="utf-8-sig"
    ) as f:
        stability = list(csv.DictReader(f))

    stability_map = {
        (r["symbol"], int(r["window_minutes"])): r
        for r in stability
    }

    stability_ok = set(stability_map) == set(EXPECTED_STABILITY)

    for key, (history, zero_std) in EXPECTED_STABILITY.items():
        r = stability_map.get(key)

        if r is None:
            stability_ok = False
            continue

        stability_ok &= (
            int(r["insufficient_history_rows"]) == history
            and int(r["zero_std_windows"]) == zero_std
            and int(r["recomputed_nulls"]) == history + zero_std
            and int(r["null_mismatches"]) == 0
            and int(r["value_mismatches"]) == 0
            and int(r["positive_std_below_1e-08"]) == 0
            and math.isfinite(float(r["maximum_absolute_zscore"]))
        )

    check(
        "zscore_recomputation",
        stability_ok,
        "Six symbol/window audits; no mismatches"
    )

    # 4. ORIGINAL CANDLE VALIDATION
    source_audit = read_json(
        FE / "zscore_source_candle_validation.json"
    )

    summaries = source_audit["summaries"]

    actual_events = {
        (r["symbol"], r["event"], int(r["window_minutes"]))
        for r in summaries
    }

    event_checks = (
        actual_events == EXPECTED_EVENTS
        and len(summaries) == 4
        and all(
            r["event_found"]
            and r["expected_rows"] == r["actual_rows"]
            and r["timestamp_gap_errors"] == 0
            and r["return_mismatches"] == 0
            and r["ohlc_errors"] == 0
            and math.isclose(
                float(r["event_stored_return"]),
                float(r["event_recomputed_return"]),
                rel_tol=1e-12,
                abs_tol=1e-15
            )
            for r in summaries
        )
    )

    check(
        "source_candle_validation",
        event_checks,
        "Four real events independently validated"
    )

    # 5. ACTUAL DELTA TABLE
    spark = (
        SparkSession.builder
        .appName("Phase3Finalization")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        delta_path = (
            "/home/jovyan/lakehouse/silver/market_features"
        )

        df = spark.read.format("delta").load(delta_path)

        total = df.count()

        counts = {
            r["symbol"]: r["count"]
            for r in df.groupBy("symbol").count().collect()
        }

        check(
            "delta_row_counts",
            total == 1051200
            and counts == {
                "BTCUSDT": 525600,
                "ETHUSDT": 525600
            },
            f"Total={total}; per symbol={counts}"
        )

        check(
            "delta_schema",
            df.columns == EXPECTED_COLUMNS,
            "Actual Delta schema matches feature contract"
        )

        duplicate_keys = (
            df.groupBy("symbol", "open_time_us")
            .count()
            .filter(F.col("count") > 1)
            .limit(1)
            .count()
        )

        null_keys = (
            df.filter(
                F.col("symbol").isNull()
                | F.col("open_time_us").isNull()
            )
            .limit(1)
            .count()
        )

        check(
            "primary_key_integrity",
            duplicate_keys == 0 and null_keys == 0,
            "Unique (symbol, open_time_us); no null keys"
        )

    finally:
        spark.stop()

    # 6. NUMERICAL STABILITY POLICY
    stability_summary = []

    for (symbol, window), r in sorted(stability_map.items()):
        stability_summary.append({
            "symbol": symbol,
            "window_minutes": window,
            "minimum_positive_std": float(
                r["minimum_positive_std"]
            ),
            "maximum_absolute_zscore": float(
                r["maximum_absolute_zscore"]
            ),
            "std_below_1e_6_diagnostic_count": int(
                r["positive_std_below_1e-06"]
            ),
            "extreme_zscore_above_100_count": int(
                r["absolute_zscore_above_100"]
            )
        })

    low_variance_events = [
        {
            "symbol": r["symbol"],
            "event": r["event"],
            "window_minutes": r["window_minutes"],
            "baseline_unique_closes": r["baseline_unique_closes"]
        }
        for r in summaries
        if int(r["baseline_unique_closes"]) <= 2
    ]

    passed = all(checks.values())

    policy = {
        "version": "1.0",
        "status": "APPROVED" if passed else "NOT_APPROVED",
        "scope": "Phase 3 numerical stability",
        "rolling_windows_minutes": [5, 15, 60],
        "baseline": {
            "method": "Previous completed observations",
            "current_observation_excluded": True,
            "standard_deviation": "Sample standard deviation"
        },
        "rules": {
            "insufficient_history": "NULL",
            "zero_standard_deviation": "NULL",
            "positive_small_standard_deviation": (
                "Preserve raw Z-score; diagnostic only"
            ),
            "extreme_zscores": "Preserve without clipping",
            "imputation": "No imputation in feature engineering",
            "rounding": "No rounding of computed features",
            "model_preprocessing": (
                "Any scaling or clipping must be fitted on "
                "training data only in Phase 4"
            )
        },
        "diagnostic_only_threshold": {
            "standard_deviation": 1e-6,
            "meaning": (
                "Reporting threshold only; NOT a validity floor"
            )
        },
        "low_variance_verified_events": low_variance_events,
        "stability_summary": stability_summary
    }

    # 7. FINAL FEATURE CONTRACT
    contract = {
        "name": "Binance Market Intelligence Feature Contract",
        "version": "1.0",
        "status": "VALIDATED" if passed else "NOT_VALIDATED",
        "source": "Binance Spot Klines",
        "interval": "1 minute",
        "period_utc": "2025-12 through 2026-11",
        "symbols": ["BTCUSDT", "ETHUSDT"],
        "grain": "One row per symbol per closed 1-minute candle",
        "primary_key": ["symbol", "open_time_us"],
        "row_counts": {
            "total": 1051200,
            "BTCUSDT": 525600,
            "ETHUSDT": 525600
        },
        "metadata_columns": [
            "symbol", "open_time_us", "open_time",
            "close_time_us", "close_time"
        ],
        "raw_market_columns": [
            "open", "high", "low", "close",
            "base_volume", "quote_volume", "trade_count",
            "taker_buy_base_asset_volume",
            "taker_buy_quote_asset_volume"
        ],
        "model_feature_candidates": MODEL_FEATURES,
        "model_feature_count": len(MODEL_FEATURES),
        "rolling_windows_minutes": [5, 15, 60],
        "numeric_storage_columns": RAW_NUMERIC + MODEL_FEATURES,
        "column_order": EXPECTED_COLUMNS,
        "null_counts": EXPECTED_NULLS,
        "null_policy": (
            "Initial returns and incomplete rolling windows "
            "remain NULL. Zero-standard-deviation Z-scores "
            "remain NULL. No synthetic imputation."
        ),
        "timestamp_timezone": "UTC",
        "numerical_stability_policy": (
            "numerical_stability_policy.json"
        ),
        "model_input_note": (
            "The 21 feature candidates are frozen. "
            "Phase 4 must preserve chronological splits and "
            "fit preprocessing on training data only."
        ),
        "validation_checks": checks
    }

    # 8. WRITE ALL THREE FINAL REPORTS
    FE.mkdir(parents=True, exist_ok=True)

    policy_path = FE / "numerical_stability_policy.json"
    contract_path = FE / "final_feature_contract.json"
    validation_path = FE / "phase3_final_validation.json"

    policy_path.write_text(
        json.dumps(policy, indent=2), encoding="utf-8"
    )

    contract_path.write_text(
        json.dumps(contract, indent=2), encoding="utf-8"
    )

    report = {
        "phase": 3,
        "name": "Feature Engineering",
        "status": "PASS" if passed else "FAIL",
        "verified_at": datetime.now(timezone.utc).isoformat(),
        "checks_passed": sum(checks.values()),
        "checks_total": len(checks),
        "checks": checks,
        "details": details,
        "outputs": [
            str(policy_path.relative_to(ROOT)),
            str(contract_path.relative_to(ROOT)),
            str(validation_path.relative_to(ROOT))
        ],
        "next_phase": "Phase 4 - Anomaly Detection"
        if passed else None
    }

    validation_path.write_text(
        json.dumps(report, indent=2), encoding="utf-8"
    )

    print("\n========== FINAL RESULTS ==========")
    print(f"Checks: {sum(checks.values())}/{len(checks)}")
    print("Numerical policy:", policy_path)
    print("Feature contract:", contract_path)
    print("Final validation:", validation_path)

    if passed:
        print("\nPHASE_3_COMPLETED_SUCCESSFULLY")
    else:
        print("\nPHASE_3_VALIDATION_FAILED")
        print("Inspect failed checks before proceeding.")

    assert passed, "Phase 3 cannot be closed until all checks pass."


if __name__ == "__main__":
    main()
