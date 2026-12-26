"""Check archived phases 6–9 and optionally a fresh snapshot, without Spark.

This checks recorded evidence, not current WebSocket or Kafka availability.
Run python tests/verify_delivery.py [monitoring/snapshot.json].
"""
import argparse
import json
import math
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))

from streaming.common.phase6_contract import SUPPORTED_SYMBOLS, combine_alerts

ARCHIVE = ROOT / "evidence"
MIN = timedelta(minutes=1)
TABLES = ("candles", "scores", "alerts", "holdout", "forecasts")


def load(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def require(condition, message):
    if not condition:
        raise ValueError(message)


def utc(value):
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(stamp.utcoffset() == timedelta(0), f"Expected UTC: {value}")
    return stamp


def check_metrics(meta):
    size = meta["split_rows"]
    cuts = meta["cut_times_utc"]
    require(meta["horizon_minutes"] == 5 and cuts["train_end"] < cuts["validation_end"]
            and 0 < meta["fit_rows"] <= size["train"] and size["validation"] > 0, "Invalid split")
    require(0 <= meta["prediction_threshold_selected_on_validation"] <= 1, "Invalid decision threshold")
    for key in ("test_random_forest", "test_recent_volatility_baseline"):
        stats = meta[key]
        tp, fp, fn, n = (stats[k] for k in ("tp", "fp", "fn", "rows"))
        tn = n - tp - fp - fn
        require(n == size["test"] > 0 and min(tp, fp, fn, tn) >= 0 and stats.get("tn", tn) == tn
                and tp + fn == stats["positives"] == meta["test_random_forest"]["positives"],
                f"Inconsistent confusion matrix for {key}")
        for metric, num, den in (("precision", tp, tp+fp), ("recall", tp, tp+fn),
                                 ("f1", 2*tp, 2*tp+fp+fn), ("accuracy", tp+tn, n),
                                 ("prevalence", tp+fn, n)):
            if metric in ("accuracy", "prevalence") and metric not in stats:
                continue  # archived reports predate these fields
            require(math.isclose(stats[metric], num / den) if den else stats[metric] is None,
                    f"Inconsistent {metric} for {key}")
        require(all(0 <= stats[k] <= 1 for k in ("pr_auc", "roc_auc")), f"Invalid AUC for {key}")


def check_predictions(meta, holdout, forecasts, candles, legacy):
    kind = meta.get("target_kind", "realized-p90")
    require(kind in ("realized-p90", "return-1pct"), "Unknown target")
    cutoff = datetime.fromisoformat(meta["cut_times_utc"]["validation_end"]).replace(tzinfo=timezone.utc)
    matched = 0
    for source in (holdout, forecasts):
        for (symbol, stamp), row in source.items():
            probability = row["probability_high_volatility"]
            require(0 <= probability <= 1 and row.get("target_kind", kind) == kind
                    and row["predict_high_volatility"] == (probability >= meta["prediction_threshold_selected_on_validation"]),
                    f"Prediction mismatch at {stamp}")
            # The original replay stored the final candle close in target_end_time.
            end = stamp + (6 if legacy and source is forecasts else 5) * MIN
            require(utc(row["decision_time"]) == stamp + MIN and utc(row["target_end_time"]) == end,
                    f"Incorrect forecast clock at {stamp}")
            if source is forecasts:
                require(not {"label", "future_rv_5m", "future_abs_return_5m", "outcome_observed_at"} & row.keys(),
                        "Operational prediction contains future observations")
                if "outcome_due_at" in row:
                    require(utc(row["outcome_due_at"]) == stamp + 6*MIN, "Incorrect due time")
                continue
            require(stamp >= cutoff and utc(row["outcome_observed_at"]) == stamp + 6*MIN, "Invalid holdout window")
            fixed = kind == "return-1pct"
            target = row["future_abs_return_5m" if fixed else "future_rv_5m"]
            threshold = 0.01 if fixed else meta["thresholds_training_only"][symbol]["future_rv_p90"]
            require(math.isfinite(target) and target >= 0 and row["label_threshold"] == threshold
                    and row["label"] == (target >= threshold if fixed else target > threshold), "Invalid target label")
            window = [candles.get((symbol, stamp + i*MIN)) for i in range(6)]
            if all(c and c["data_origin"] == "historical_exchange" for c in window):
                closes = [c["close"] for c in window]
                measured = (abs(closes[-1] / closes[0] - 1) if fixed else
                            math.sqrt(sum(math.log(b/a)**2 for a, b in zip(closes, closes[1:]))))
                require(math.isclose(target, measured, abs_tol=1e-12), f"Incorrect realized outcome at {stamp}")
                matched += 1
    return matched


def check_alerts(scores, alerts, archived):
    # The archived replay was scored by the earlier 17-variable detectors.
    limits = {r["symbol"]: r for r in load(ARCHIVE / "detector-thresholds.json" if archived
                                           else ROOT / "docs/anomaly_detection/model_thresholds.json")}
    for (symbol, stamp), score in scores.items():
        if not archived and score.get("model_version") != limits[symbol]["model_version"]:
            continue  # scored live before the current models were trained
        rule = score["rule_alert"]
        forest, distance = score["iforest_score"], score["kmeans_distance_score"]
        require(rule in (0, 1) and 0 <= forest <= 1 and 0 <= distance < math.inf, "Invalid detector scores")
        flag, names, level = combine_alerts(rule, forest >= limits[symbol]["iforest_threshold"],
                                           distance >= limits[symbol]["kmeans_distance_threshold"])
        alert = alerts.get((symbol, stamp))
        require(score["anomaly_alert"] == flag == bool(alert) and score["alert_severity"] == level,
                f"Alert flag or severity mismatch at {stamp}")
        if alert:
            require(alert["alert_id"] == f"{symbol}_{stamp:%Y%m%d%H%M}" and alert["alert_sources"] == names
                    and all(alert[k] == score[k] for k in ("iforest_score", "kmeans_distance_score",
                                                           "alert_severity", "data_origin")), "Alert payload mismatch")
    if archived:  # separate recent exports may have alerts older than the truncated score table
        require(alerts.keys() <= scores.keys(), "Archived alert missing its score")


def verify(snapshot, archived=False):
    generated = utc(snapshot["generated_at"])
    require(snapshot["timezone"] == "UTC", "Invalid time zone")
    audit, meta = snapshot["convergence"], snapshot["metrics"]
    replay = audit["replay_enabled"]
    origins = {"exchange_backfill", "live_stream"} if not archived else set()
    if replay:
        origins.add("historical_replay")
    rows = {}
    for name in TABLES:
        valid = ({"historical_holdout"} if name == "holdout" else
                 origins | {"historical_exchange"} if name == "candles" else origins)
        table = snapshot.get(name)
        index = rows[name] = {}
        if table is None:
            continue
        require(table["delta_version"] >= 0, f"Invalid {name} Delta version")
        for row in table["rows"]:
            symbol, stamp = row["symbol"], utc(row["open_time"])
            require(symbol in SUPPORTED_SYMBOLS and row["data_origin"] in valid, f"Unexpected {name} provenance")
            require(not (stamp.second or stamp.microsecond) and stamp + MIN <= generated, f"Unclosed {name} minute")
            if name == "holdout":
                require(utc(row["outcome_observed_at"]) <= generated, "Outcome unavailable at export")
            require((symbol, stamp) not in index, f"Duplicate {name} minute")
            index[symbol, stamp] = row
    candles = rows["candles"]
    counts = Counter((s, c["data_origin"]) for (s, _), c in candles.items())
    full = {(r["symbol"], r["data_origin"]): r["count"] for r in audit["sources"]}
    require(candles and counts.keys() == full.keys() and len(full) == len(audit["sources"])
            and all(counts[k] <= full[k] for k in full) and audit["overlapping_keys_resolved"] >= 0
            and min(audit["missing_minutes_preserved"].values()) >= 0, "Invalid convergence totals")
    for c in candles.values():
        require(0 < c["low"] <= min(c["open"], c["close"]) <= max(c["open"], c["close"]) <= c["high"] < math.inf
                and min(c["base_volume"], c["quote_volume"], c["trade_count"]) >= 0, "Invalid OHLCV")
    check_alerts(rows["scores"], rows["alerts"], archived)
    check_metrics(meta)
    matched = check_predictions(meta, rows["holdout"], rows["forecasts"], candles, archived)
    if archived:
        require(meta == load(ARCHIVE / "forecast-metrics.json") and audit == load(ARCHIVE / "convergence-audit.json"),
                "Archived snapshot differs from recorded reports")
        parity = load(ARCHIVE / "exchange-candle-parity.json")
        require(not parity["mismatches"] and parity["data_origins"] == ["historical_replay"]
                and all(c["open_time"].startswith(parity["date_utc"]) for c in candles.values()
                        if c["data_origin"] == "historical_replay")
                and all(parity["max_absolute_difference"][k] == 0 for k in ("open", "high", "low", "close", "trade_count")),
                "Exchange candle parity failed")
        for symbol in SUPPORTED_SYMBOLS:
            key = symbol, "historical_replay"
            require(counts[key] == full[key] == parity["matched"][symbol] >= 60, "Replay parity count mismatch")
        require(all(rows.values()) and matched > 0, "Missing archived outputs")
    return {name: len(table) for name, table in rows.items()} | {"recomputed_holdout": matched}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path, nargs="?")
    args = parser.parse_args()
    print("Archived replay evidence", verify(load(ARCHIVE / "dashboard-snapshot.json"), archived=True))
    if args.snapshot:
        print("Local snapshot", verify(load(args.snapshot)))
