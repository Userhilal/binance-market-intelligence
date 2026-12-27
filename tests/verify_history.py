"""Read-only audit for phases 1–5, using the monthly archives and saved reports.

Run python tests/verify_history.py with NumPy. Add --models in the project's
ML environment to rescore the entire test split with the trusted joblib files.
This does not create or modify Delta tables, reports, models or checkpoints.
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))

from machine_learning.features.contract import FLOORED_RETURN_WINDOWS, LOW_STD_FLOOR
from streaming.common.phase6_contract import BASE_FEATURES, ML_FEATURES, SIGNED_LOG_FEATURES
from tests import audit_historical as raw

DOCS = ROOT / "docs"
DETECTION = DOCS / "anomaly_detection"
FEATURES = DOCS / "feature_engineering"


def check(condition, message):
    if not condition:
        raise ValueError(message)


def load(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def records(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def read_history(symbol):
    previous = None
    blocks = []
    for year, month in raw.generate_months():
        report, previous = raw.audit_month(symbol, year, month, previous)
        check(report["status"] == "PASS", f"{symbol} failed monthly checks: {report}")
        period = report["month"]
        path = raw.DATA_ROOT / period / symbol / f"{symbol}-1m-{period}.csv"
        blocks.append(np.loadtxt(path, delimiter=",", usecols=(0, 4, 5, 7, 8, 9)))
    candles = np.vstack(blocks)
    check(len(blocks) == 12 and len(candles) == 525_600, f"{symbol} coverage")
    print(f"{symbol} 1 PASS  {len(blocks)} ZIP / CSV pairs, {len(candles):,} minutes", flush=True)
    return candles.T.copy()


def verify_profiles(symbol, candles):
    _, close, volume, quote, trades, _ = candles
    profile = DOCS / "profiling"
    (stats_file,) = (profile / "descriptive_statistics").glob("*.csv")
    (returns_file,) = (profile / "returns_volatility").glob("*.csv")
    returns = np.log(close[1:] / close[:-1])
    for path, expected in [
        (stats_file, {"row_count": len(close), "close_mean": close.mean(), "close_min": close.min(),
                      "close_max": close.max()}),
        (returns_file,
         {"valid_returns": len(returns), "stddev_log_return_pct": returns.std(ddof=1) * 100}),
        (profile / "volume_activity/volume_activity_summary.csv",
         {"total_base_volume": volume.sum(), "total_quote_volume_usdt": quote.sum(),
          "total_trades": trades.sum()}),
    ]:
        (row,) = [r for r in records(path) if r["symbol"] == symbol]
        for field, value in expected.items():
            check(np.isclose(float(row[field]), value, rtol=1e-9, atol=1e-12), f"{symbol} {field}")
    print(f"{symbol} 2 PASS  price, returns and volume profiles")


def engineer(candles, floor=LOW_STD_FLOOR):
    """Independent NumPy implementation. All windows end before the observation."""
    times, close, volume, _, trades, taker = candles
    hours = (times // (60 * raw.MINUTE_US)) % 24

    def ratio(values):
        previous = np.r_[np.nan, values[:-1]]
        return values / np.where(previous > 0, previous, np.nan)

    log_returns = np.log(ratio(close))
    cols = {
        "simple_return_1m": ratio(close) - 1, "log_return_1m": log_returns,
        "abs_log_return": np.abs(log_returns), "volume_change_1m": ratio(volume) - 1,
        "trades_change_1m": ratio(trades) - 1, "taker_buy_ratio": taker / np.where(volume > 0, volume, np.nan),
        "hour_utc": hours, "hour_sin": np.sin(2 * np.pi * hours / 24),
        "hour_cos": np.cos(2 * np.pi * hours / 24),
    }
    for n in (5, 15, 60):
        for name, values in [("return", log_returns), ("volume", volume), ("trades", trades)]:
            prior = np.lib.stride_tricks.sliding_window_view(values[:-1], n)
            # Bound temporary arrays even for the 60-minute window.
            std = np.full(len(values), np.nan)
            for start in range(0, len(prior), 32_768):
                block = prior[start:start + 32_768]
                std[n + start:n + start + len(block)] = block.std(axis=1, ddof=1)
            if name == "return":
                cols[f"volatility_{n}m"] = std
            diff = values[n:] - prior.mean(axis=1)
            if name == "return" and floor and n in FLOORED_RETURN_WINDOWS:
                std = np.maximum(std, floor)
            cols[f"{name}_zscore_{n}m"] = np.r_[np.full(n, np.nan), diff / np.where(std[n:] > 0, std[n:], np.nan)]
    return cols


def verify_features(symbol, cols, unfloored):
    audit = load(FEATURES / "feature_audit.json")
    readiness = load(FEATURES / "feature_readiness_audit.json")
    checks = audit["data_quality_checks"]
    check(len(checks) == 12 and all(checks.values()) and all(audit["feature_checks"].values())
          and all(readiness["checks"].values()),
          "Spark feature audit checks")
    check(audit["feature_rows"] == audit["delta_rows_verified"] == readiness["total_rows"] == 1_051_200,
          "Inconsistent historical feature counts")
    check(len(cols) == audit["feature_count"] == 21
          and set(cols) == set(audit["feature_columns"]) and audit["feature_columns"] == BASE_FEATURES,
          "Historical feature contract")
    (nulls,) = [r for r in readiness["null_counts_by_symbol"] if r["symbol"] == symbol]
    for name, values in cols.items():
        check(np.isnan(values).sum() == nulls[name] and not np.isinf(values).any(),
              f"{symbol} invalid values for {name}")
    stability = records(FEATURES / "zscore_stability_audit.csv")
    for n in (5, 15, 60):
        (row,) = [r for r in stability if r["symbol"] == symbol and int(r["window_minutes"]) == n]
        vol, z = cols[f"volatility_{n}m"], unfloored[f"return_zscore_{n}m"]
        check(np.isnan(vol).sum() == int(row["insufficient_history_rows"]) == n + 1
              and (vol == 0).sum() == int(row["zero_std_windows"])
              and ((vol > 0) & (vol < 1e-6)).sum() == int(row["positive_std_below_1e-06"])
              and np.isclose(np.nanmax(np.abs(z)), float(row["maximum_absolute_zscore"]), rtol=1e-8)
              and int(row["null_mismatches"]) == int(row["value_mismatches"]) == 0,
              f"{symbol} {n}m Z-score stability")
    print(f"{symbol} 3 PASS  {len(cols)} features recomputed, null counts match, {len(checks)} Spark checks recorded")


def verify_splits(symbol, times, cols, config, prep):
    check(prep["model_input_features"] == BASE_FEATURES and prep["transformed_model_feature_columns"] == ML_FEATURES,
          "Phase 4 and streaming feature vectors differ")
    valid = np.logical_and.reduce([np.isfinite(cols[name]) for name in BASE_FEATURES])
    warmup = max(config["rolling_windows_minutes"]) + 1
    check(np.array_equal(np.flatnonzero(~valid), np.arange(warmup)), f"{symbol} exclusions beyond warm-up")
    threshold = config["rule_zscore_threshold"]
    price = np.abs(cols["return_zscore_60m"])
    score = (price >= threshold).astype(int)
    for kind in ["volume", "trades"]:
        score += np.maximum(cols[f"{kind}_zscore_15m"], cols[f"{kind}_zscore_60m"]) >= threshold
    flags = (score >= 2) | (price >= config["extreme_price_zscore_threshold"])
    total = int(valid.sum())
    bounds = [warmup, warmup + int(np.ceil(total * config["train_fraction"])),
              warmup + int(np.ceil(total * (config["train_fraction"] + config["validation_fraction"]))), len(times)]
    splits = {}
    sensitivity = records(DETECTION / "threshold_sensitivity.csv")
    for i, split in enumerate(["train", "validation", "test"]):
        (row,) = [r for r in prep["split_summary"] if r["symbol"] == symbol and r["split"] == split]
        section = splits[split] = slice(bounds[i], bounds[i + 1])
        window = times[section]
        check(len(window) == row["row_count"] and flags[section].sum() == row["rule_alert_count"],
              f"{symbol} {split} rows or rule flags")
        (baseline,) = [r for r in sensitivity if r["symbol"] == symbol and r["split"] == split
                       and float(r["zscore_threshold"]) == threshold]
        check(row["rule_alert_count"] == int(baseline["candidate_alerts"])
              and float(baseline["alert_rate"]) == flags[section].mean(), f"{symbol} {split} rule sensitivity")
        for timestamp, field in [(window[0], "first_timestamp"), (window[-1], "last_timestamp")]:
            check(datetime.fromtimestamp(timestamp / 1e6, timezone.utc).strftime("%Y-%m-%d %H:%M:%S") == row[field],
                  f"{symbol} {split} {field}")
    print(f"{symbol} 4 PASS  {warmup} warm-up rows excluded, {total:,} prepared, chronological splits and rule alerts match")
    return splits["test"], score, flags


def rescore(symbol, cols, test, threshold, path):
    import joblib
    from threadpoolctl import threadpool_limits

    model = joblib.load(path)
    check(model["feature_columns"] == ML_FEATURES, f"{symbol} saved feature order")
    for key in ("symbol", "threshold_quantile", "fit_cutoff_us", "fit_sample_rows",
                "calibration_sample_rows", "model_version", "iforest_threshold", "kmeans_threshold"):
        check(model[key] == threshold["kmeans_distance_threshold" if key == "kmeans_threshold" else key],
              f"{symbol} saved model {key}")
    matrix = np.column_stack([cols[name][test] for name in BASE_FEATURES])
    for i, name in enumerate(BASE_FEATURES):
        if name in SIGNED_LOG_FEATURES:
            matrix[:, i] = np.sign(matrix[:, i]) * np.log1p(np.abs(matrix[:, i]))
    with threadpool_limits(limits=1):
        scaled = model["scaler"].transform(matrix)
        return {"isolation_forest": -model["isolation_forest"].score_samples(scaled),
                "minibatch_kmeans": model["kmeans"].transform(scaled).min(axis=1)}


def verify_detectors(symbol, candles, cols, test, rule, flags, models, report, config):
    (threshold,) = [r for r in load(DETECTION / "model_thresholds.json") if r["symbol"] == symbol]
    check(threshold["threshold_quantile"] == report["model_threshold_quantile"] == config["model_threshold_quantile"],
          f"{symbol} calibration policy")
    model_path = ROOT / "models/anomaly_detection" / f"{symbol.lower()}_anomaly_models.joblib"
    check(model_path.stat().st_size > 0 and model_path.name == Path(report["model_artifacts"][symbol]).name,
          f"{symbol} missing detector bundle")
    scores, alerts = {"rule": rule[test]}, {"rule": flags[test]}
    if models:
        scores.update(rescore(symbol, cols, test, threshold, model_path))
        alerts["isolation_forest"] = scores["isolation_forest"] >= threshold["iforest_threshold"]
        alerts["minibatch_kmeans"] = scores["minibatch_kmeans"] >= threshold["kmeans_distance_threshold"]
    times, close, volume, _, trades, _ = candles[:, test]
    if models:
        (overlap,) = [r for r in records(DETECTION / "alert_overlap_matrix.csv")
                      if r["symbol"] == symbol and r["split"] == "test"]
        check(np.logical_or.reduce(list(alerts.values())).sum() == int(overlap["any_detector_alerts"])
              and np.logical_and.reduce(list(alerts.values())).sum() == int(overlap["all_three"]),
              f"{symbol} detector overlap")
        drift = [r for r in records(DETECTION / "monthly_test_score_drift.csv") if r["symbol"] == symbol]
        months = times.astype("datetime64[us]").astype("datetime64[M]")
        check(len(drift) == len(np.unique(months)), f"{symbol} missing monthly test periods")
        for row in drift:
            period = months == np.datetime64(row["month"], "M")
            check(period.sum() == int(row["row_count"]), f"{symbol} {row['month']} coverage")
            for detector, prefix in [("rule", "rule"), ("isolation_forest", "iforest"),
                                     ("minibatch_kmeans", "kmeans")]:
                check(np.isclose(alerts[detector][period].mean(), float(row[f"{prefix}_alert_rate"])),
                      f"{symbol} {row['month']} {detector} alert rate")
    rows = records(DETECTION / "top_anomalies_test.csv")
    rates = report["evaluation"]["validation_and_test_alert_rates"]
    for detector in ("rule", "isolation_forest", "minibatch_kmeans"):
        (summary,) = [r for r in rates if (r["symbol"], r["split"], r["model"]) == (symbol, "test", detector)]
        check(summary["row_count"] == len(times) and summary["alert_rate"] == summary["alert_count"] / len(times),
              f"{symbol} {detector} test report")
        top = sorted([r for r in rows if r["symbol"] == symbol and r["model"] == detector], key=lambda r: int(r["rank"]))
        check([int(r["rank"]) for r in top] == list(range(1, 51)), f"{symbol} {detector} ranks")
        indices = np.searchsorted(times, [int(r["open_time_us"]) for r in top])
        for field, values in [("open_time_us", times), ("close", close), ("base_volume", volume),
                              ("trade_count", trades), ("log_return_1m", cols["log_return_1m"][test])]:
            np.testing.assert_allclose(values[indices], [float(r[field]) for r in top],
                                       rtol=0, atol=1e-13, err_msg=f"{symbol} {detector} {field}")
        if detector in alerts:
            check(alerts[detector].sum() == summary["alert_count"], f"{symbol} {detector} test alert total")
            ranked = np.argsort(-scores[detector], kind="stable")
            np.testing.assert_array_equal(indices, ranked[alerts[detector][ranked]][:50])
            np.testing.assert_allclose(scores[detector][indices], [float(r["anomaly_score"]) for r in top], rtol=1e-8)
    mode = "all three detectors rescored" if models else "rule rescored, joblib inference skipped (use --models)"
    print(f"{symbol} 5 PASS  150 ranked entries match raw candles, {len(times):,} test rows, {mode}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--models", action="store_true", help="load trusted joblib bundles and verify all test rankings")
    args = parser.parse_args()
    if args.models:
        import sklearn
        if sklearn.__version__ != "1.7.1":
            raise RuntimeError(f"Model verification requires scikit-learn 1.7.1; found {sklearn.__version__}")
    config = load(ROOT / "config/anomaly_detection.json")
    prep = load(DETECTION / "phase4_preparation_audit.json")
    report = load(DETECTION / "phase5_evaluation_report.json")
    check(len(list(raw.DATA_ROOT.glob("*/*/*.csv"))) == 24, "Expected 24 monthly CSV files")
    check(prep["input_rows"] == 1_051_200 and prep["retained_rows"] == report["scored_rows"] == 1_051_078
          and prep["excluded_rows_for_missing_or_non_finite_model_features"] == 122, "Phases 3–5 count reconciliation")
    for symbol in raw.SYMBOLS:
        candles = read_history(symbol)
        verify_profiles(symbol, candles)
        cols = engineer(candles)
        # The stability study examined the scores before the floor was introduced.
        verify_features(symbol, cols, engineer(candles, floor=None))
        test, rule, flags = verify_splits(symbol, candles[0], cols, config, prep)
        verify_detectors(symbol, candles, cols, test, rule, flags, args.models, report, config)
        del candles, cols


if __name__ == "__main__":
    main()
