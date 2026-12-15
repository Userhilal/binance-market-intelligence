#!/usr/bin/env python3
"""
Phase 5 final validation for Binance Market Intelligence.

Read-only with respect to Delta datasets and model artifacts.
Writes validation evidence only under docs/anomaly_detection.

Run inside the Spark container:
docker compose exec -T spark bash scripts/spark_batch.sh machine_learning/validation/04_finalize_phase5.py
"""

from __future__ import annotations

import csv
import json
import math
from pathlib import Path
from typing import Any

import joblib
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = ROOT / "config" / "anomaly_detection.json"
MINUTE_US = 60_000_000
EXPECTED_SYMBOLS = ["BTCUSDT", "ETHUSDT"]
EXPECTED_SPLITS = ["train", "validation", "test"]
EXPECTED_MODELS = ["isolation_forest", "minibatch_kmeans", "rule"]


def load_json(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise FileNotFoundError(f"Required JSON file not found: {path}")
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, default=str)


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    fieldnames = list(dict.fromkeys(key for row in rows for key in row))
    with path.open("w", newline="", encoding="utf-8-sig") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def finite_condition(column_name: str):
    value = F.col(column_name).cast("double")
    return (
        value.isNotNull()
        & ~F.isnan(value)
        & ~value.isin(float("inf"), float("-inf"))
    )


def validate_model_artifacts(model_dir: Path, symbols: list[str]) -> list[dict[str, Any]]:
    results = []
    required_keys = {
        "symbol",
        "feature_columns",
        "scaler",
        "isolation_forest",
        "kmeans",
        "iforest_threshold",
        "kmeans_threshold",
    }

    for symbol in symbols:
        path = model_dir / f"{symbol.lower()}_anomaly_models.joblib"
        item: dict[str, Any] = {
            "symbol": symbol,
            "path": str(path),
            "exists": path.is_file(),
            "size_bytes": path.stat().st_size if path.is_file() else 0,
            "loadable": False,
            "required_components_present": False,
        }
        if path.is_file() and path.stat().st_size > 0:
            bundle = joblib.load(path)
            item["loadable"] = True
            item["required_components_present"] = required_keys.issubset(bundle)
            item["bundle_symbol_matches"] = bundle.get("symbol") == symbol
            item["feature_count"] = len(bundle.get("feature_columns", []))
            item["iforest_threshold_finite"] = math.isfinite(
                float(bundle.get("iforest_threshold", float("nan")))
            )
            item["kmeans_threshold_finite"] = math.isfinite(
                float(bundle.get("kmeans_threshold", float("nan")))
            )
        results.append(item)
    return results


def build_overlap_report(scored, report_dir: Path) -> list[dict[str, Any]]:
    flags = ["iforest_alert", "kmeans_alert", "rule_alert"]
    for name in flags:
        invalid = scored.filter(
            F.col(name).isNull()
            | (~F.col(name).cast("int").isin(0, 1))
        ).limit(1).count()
        if invalid:
            raise RuntimeError(f"Invalid or null detector flag found: {name}")

    iforest = F.col("iforest_alert").cast("int") == 1
    kmeans = F.col("kmeans_alert").cast("int") == 1
    rule = F.col("rule_alert").cast("int") == 1

    def count_where(condition):
        return F.sum(F.when(condition, 1).otherwise(0)).cast("long")

    aggregations = [
        F.count("*").alias("rows"),
        count_where(iforest).alias("iforest_alerts"),
        count_where(kmeans).alias("kmeans_alerts"),
        count_where(rule).alias("rule_alerts"),
        count_where(iforest | kmeans | rule).alias("any_detector_alerts"),
        count_where(iforest & kmeans & rule).alias("all_three"),
        count_where(iforest & ~kmeans & ~rule).alias("iforest_only"),
        count_where(kmeans & ~iforest & ~rule).alias("kmeans_only"),
        count_where(rule & ~iforest & ~kmeans).alias("rule_only"),
    ]

    pairs = {
        "iforest_kmeans": (iforest, kmeans),
        "iforest_rule": (iforest, rule),
        "kmeans_rule": (kmeans, rule),
    }
    for pair_name, (left, right) in pairs.items():
        aggregations.extend([
            count_where(left & right).alias(f"{pair_name}_intersection"),
            count_where(left | right).alias(f"{pair_name}_union"),
        ])

    summary = scored.groupBy("symbol", "split").agg(*aggregations)
    for pair_name in pairs:
        intersection = F.col(f"{pair_name}_intersection")
        union = F.col(f"{pair_name}_union")
        summary = summary.withColumn(
            f"{pair_name}_jaccard",
            F.when(union > 0, intersection / union),
        )

    split_order = (
        F.when(F.col("split") == "train", 1)
        .when(F.col("split") == "validation", 2)
        .when(F.col("split") == "test", 3)
        .otherwise(99)
    )
    rows = [
        row.asDict(recursive=True)
        for row in summary.orderBy("symbol", split_order).collect()
    ]
    write_csv(report_dir / "alert_overlap_matrix.csv", rows)
    return rows


def inspect_top_anomaly_windows(
    spark: SparkSession,
    config: dict[str, Any],
    report_dir: Path,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], dict[str, Any]]:
    top_path = report_dir / "top_anomalies_test.csv"
    if not top_path.is_file():
        raise FileNotFoundError(f"Top-anomaly report not found: {top_path}")

    top_raw = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(top_path))
    )
    required_top = {"symbol", "model", "rank", "anomaly_score", "open_time_us"}
    missing = sorted(required_top - set(top_raw.columns))
    if missing:
        raise RuntimeError(f"Top-anomaly CSV missing columns: {missing}")

    top5 = (
        top_raw
        .withColumn("rank", F.col("rank").cast("int"))
        .withColumn("anomaly_score", F.col("anomaly_score").cast("double"))
        .withColumn("open_time_us", F.col("open_time_us").cast("long"))
        .filter(F.col("rank") <= 5)
        .select("symbol", "model", "rank", "anomaly_score", "open_time_us")
        .orderBy("symbol", "model", "rank")
    )

    selected = [row.asDict() for row in top5.collect()]
    if not selected:
        raise RuntimeError("No top anomalies were found in top_anomalies_test.csv.")

    group_counts: dict[str, int] = {}
    for row in selected:
        key = f"{row['symbol']}|{row['model']}"
        group_counts[key] = group_counts.get(key, 0) + 1

    expected_groups = {
        f"{symbol}|{model}"
        for symbol in EXPECTED_SYMBOLS
        for model in EXPECTED_MODELS
    }
    actual_groups = set(group_counts)
    missing_groups = sorted(expected_groups - actual_groups)
    short_groups = sorted(key for key, count in group_counts.items() if count < 5)

    event_schema = StructType([
        StructField("event_id", IntegerType(), False),
        StructField("symbol", StringType(), False),
        StructField("model", StringType(), False),
        StructField("rank", IntegerType(), False),
        StructField("anomaly_score", DoubleType(), False),
        StructField("event_timestamp_us", LongType(), False),
    ])
    event_rows = [
        (
            index,
            str(row["symbol"]),
            str(row["model"]),
            int(row["rank"]),
            float(row["anomaly_score"]),
            int(row["open_time_us"]),
        )
        for index, row in enumerate(selected, start=1)
    ]
    events = spark.createDataFrame(event_rows, schema=event_schema)

    # Use the original Silver feature Delta for context. This retains valid
    # market observations that may have been excluded from model fitting
    # because an unrelated model feature was null or non-finite.
    features = spark.read.format("delta").load(config["feature_delta_path"])
    required_features = {
        "symbol", "open_time_us", "open_time", "close",
        "log_return_1m", "base_volume", "trade_count",
    }
    missing_features = sorted(required_features - set(features.columns))
    if missing_features:
        raise RuntimeError(
            "Silver feature Delta is missing context columns: "
            + ", ".join(missing_features)
        )

    condition = (
        (F.col("e.symbol") == F.col("f.symbol"))
        & (
            F.col("f.open_time_us")
            >= F.col("e.event_timestamp_us") - F.lit(5 * MINUTE_US)
        )
        & (
            F.col("f.open_time_us")
            <= F.col("e.event_timestamp_us") + F.lit(5 * MINUTE_US)
        )
    )

    joined = (
        events.alias("e")
        .join(features.alias("f"), condition, "left")
        .select(
            F.col("e.event_id"),
            F.col("e.symbol"),
            F.col("e.model"),
            F.col("e.rank"),
            F.col("e.anomaly_score"),
            F.col("e.event_timestamp_us"),
            F.col("f.open_time_us"),
            F.col("f.open_time"),
            F.col("f.close").cast("double").alias("close"),
            F.col("f.log_return_1m").cast("double").alias("log_return_1m"),
            F.col("f.base_volume").cast("double").alias("base_volume"),
            F.col("f.trade_count").cast("double").alias("trade_count"),
            (
                (F.col("f.open_time_us") - F.col("e.event_timestamp_us"))
                / F.lit(MINUTE_US)
            ).cast("int").alias("offset_minutes"),
        )
    )

    window_rows = [
        row.asDict(recursive=True)
        for row in joined.orderBy("event_id", "offset_minutes").collect()
    ]
    write_csv(report_dir / "top_anomaly_windows.csv", window_rows)

    offset = F.col("offset_minutes")
    close = F.col("close")
    volume = F.col("base_volume")
    trades = F.col("trade_count")
    log_return = F.col("log_return_1m")

    summary = (
        joined.groupBy(
            "event_id", "symbol", "model", "rank",
            "event_timestamp_us", "anomaly_score",
        )
        .agg(
            F.count("open_time_us").alias("window_rows"),
            F.countDistinct("offset_minutes").alias("distinct_offsets"),
            F.min(offset).alias("minimum_offset_minutes"),
            F.max(offset).alias("maximum_offset_minutes"),
            F.max(F.when(offset == 0, close)).alias("event_close"),
            F.max(F.when(offset == -5, close)).alias("close_minus_5m"),
            F.max(F.when(offset == 5, close)).alias("close_plus_5m"),
            F.min(close).alias("window_min_close"),
            F.max(close).alias("window_max_close"),
            F.max(F.when(offset == 0, log_return)).alias("event_log_return_1m"),
            F.max(F.when(offset == 0, volume)).alias("event_base_volume"),
            F.max(F.when(offset == 0, trades)).alias("event_trade_count"),
            F.avg(F.when(offset.between(-5, -1), volume)).alias("avg_volume_before"),
            F.avg(F.when(offset.between(1, 5), volume)).alias("avg_volume_after"),
            F.avg(F.when(offset.between(-5, -1), trades)).alias("avg_trades_before"),
            F.avg(F.when(offset.between(1, 5), trades)).alias("avg_trades_after"),
            F.max(F.abs(log_return)).alias("max_abs_log_return_1m"),
            F.max(volume).alias("max_base_volume_in_window"),
            F.max(trades).alias("max_trade_count_in_window"),
            F.max(F.when(offset == 0, F.lit(1)).otherwise(0)).alias("event_minute_found"),
        )
        .withColumn(
            "price_change_minus5_to_plus5_pct",
            F.when(
                F.col("close_minus_5m").isNotNull()
                & (F.col("close_minus_5m") != 0)
                & F.col("close_plus_5m").isNotNull(),
                (F.col("close_plus_5m") / F.col("close_minus_5m") - 1.0) * 100.0,
            ),
        )
        .withColumn(
            "volume_after_before_ratio",
            F.when(
                F.col("avg_volume_before").isNotNull()
                & (F.col("avg_volume_before") > 0),
                F.col("avg_volume_after") / F.col("avg_volume_before"),
            ),
        )
        .withColumn(
            "trades_after_before_ratio",
            F.when(
                F.col("avg_trades_before").isNotNull()
                & (F.col("avg_trades_before") > 0),
                F.col("avg_trades_after") / F.col("avg_trades_before"),
            ),
        )
        .withColumn(
            "window_complete",
            (F.col("window_rows") == 11)
            & (F.col("distinct_offsets") == 11)
            & (F.col("minimum_offset_minutes") == -5)
            & (F.col("maximum_offset_minutes") == 5)
            & (F.col("event_minute_found") == 1),
        )
        .orderBy("symbol", "model", "rank")
    )

    summary_rows = [
        row.asDict(recursive=True) for row in summary.collect()
    ]
    write_csv(report_dir / "top_anomaly_window_summary.csv", summary_rows)

    complete_windows = sum(bool(row["window_complete"]) for row in summary_rows)
    window_audit = {
        "top_anomaly_events_selected": len(selected),
        "expected_events_if_all_six_groups_have_five": 30,
        "symbol_model_group_counts": group_counts,
        "missing_symbol_model_groups": missing_groups,
        "groups_with_fewer_than_five_events": short_groups,
        "complete_11_minute_windows": complete_windows,
        "incomplete_windows": len(summary_rows) - complete_windows,
        "window_definition": "Five minutes before through five minutes after the event, inclusive.",
        "context_source": config["feature_delta_path"],
        "context_source_is_original_feature_delta": True,
    }
    return window_rows, summary_rows, window_audit


def main() -> None:
    config = load_json(CONFIG_PATH)
    report_dir = Path(config["report_dir"])
    model_dir = Path(config["model_dir"])
    report_dir.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("BinancePhase5FinalValidation")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print("=" * 76)
        print("BINANCE MARKET INTELLIGENCE — PHASE 5 FINAL VALIDATION")
        print("=" * 76)

        prepared = spark.read.format("delta").load(config["prepared_delta_path"])
        scored = spark.read.format("delta").load(config["scored_delta_path"])

        required_scored = {
            "symbol", "split", "open_time_us",
            "iforest_score", "iforest_alert",
            "kmeans_distance_score", "kmeans_alert",
            "rule_score", "rule_alert",
        }
        missing = sorted(required_scored - set(scored.columns))
        if missing:
            raise RuntimeError(f"Scored Delta missing columns: {missing}")

        prepared_rows = prepared.count()
        scored_rows = scored.count()
        row_count_match = prepared_rows == scored_rows

        duplicate_key_groups = (
            scored.groupBy("symbol", "open_time_us")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        required_evidence_files = [
            "model_thresholds.json",
            "model_comparison.csv",
            "model_overlap_test.csv",
            "top_anomalies_test.csv",
            "event_model_case_study.csv",
            "test_score_distributions.csv",
            "phase5_evaluation_report.json",
        ]
        evidence_file_checks = {
            name: (report_dir / name).is_file()
            and (report_dir / name).stat().st_size > 0
            for name in required_evidence_files
        }

        expected_groups = {
            (symbol, split)
            for symbol in EXPECTED_SYMBOLS
            for split in EXPECTED_SPLITS
        }
        actual_groups = {
            (row["symbol"], row["split"])
            for row in (
                scored.groupBy("symbol", "split").count().collect()
            )
        }
        groups_match = actual_groups == expected_groups

        group_counts = [
            row.asDict()
            for row in (
                scored.groupBy("symbol", "split")
                .count()
                .orderBy("symbol", "split")
                .collect()
            )
        ]

        score_columns = ["iforest_score", "kmeans_distance_score"]
        score_checks = {}
        for column in score_columns:
            invalid_count = scored.filter(~finite_condition(column)).count()
            score_checks[column] = {
                "invalid_or_non_finite_rows": invalid_count,
                "passed": invalid_count == 0,
            }

        artifact_results = validate_model_artifacts(model_dir, EXPECTED_SYMBOLS)
        artifacts_pass = all(
            item.get("exists")
            and item.get("size_bytes", 0) > 0
            and item.get("loadable")
            and item.get("required_components_present")
            and item.get("bundle_symbol_matches")
            and item.get("iforest_threshold_finite")
            and item.get("kmeans_threshold_finite")
            for item in artifact_results
        )

        overlap_rows = build_overlap_report(scored, report_dir)
        window_rows, window_summary, window_audit = inspect_top_anomaly_windows(
            spark, config, report_dir
        )

        # Verify the existing Phase 5 evaluation report is present and honest
        # about the absence of labelled ground truth.
        evaluation_path = report_dir / "phase5_evaluation_report.json"
        evaluation_report = load_json(evaluation_path)
        no_ground_truth_disclosed = (
            evaluation_report.get("ground_truth_available") is False
            and evaluation_report.get("metrics_not_reported") is not None
        )

        # Check that the known historical case studies are found and marked
        # as excluded from fitting/calibration.
        event_case_path = report_dir / "event_model_case_study.csv"
        event_case_rows = []
        if event_case_path.is_file():
            with event_case_path.open("r", encoding="utf-8-sig", newline="") as handle:
                event_case_rows = list(csv.DictReader(handle))
        event_cases_found = (
            len(event_case_rows) == 2
            and all(row.get("event_found_in_prepared_dataset") == "True" for row in event_case_rows)
            and all(row.get("case_study_exclusion") in ("1", "true", "True") for row in event_case_rows)
        )

        windows_complete = (
            window_audit["top_anomaly_events_selected"] == 30
            and not window_audit["missing_symbol_model_groups"]
            and not window_audit["groups_with_fewer_than_five_events"]
            and window_audit["incomplete_windows"] == 0
        )

        checks = {
            "prepared_and_scored_row_counts_match": row_count_match,
            "no_duplicate_scored_symbol_timestamp_keys": duplicate_key_groups == 0,
            "all_required_phase5_evidence_reports_present": all(evidence_file_checks.values()),
            "all_six_symbol_split_groups_present": groups_match,
            "isolation_forest_and_kmeans_scores_are_finite": all(
                item["passed"] for item in score_checks.values()
            ),
            "both_symbol_model_artifacts_load_and_contain_required_components": artifacts_pass,
            "top_five_events_exist_for_all_six_symbol_model_groups": (
                window_audit["top_anomaly_events_selected"] == 30
                and not window_audit["missing_symbol_model_groups"]
                and not window_audit["groups_with_fewer_than_five_events"]
            ),
            "all_top_anomaly_context_windows_have_11_minutes": windows_complete,
            "historical_case_studies_found_and_excluded_from_fit": event_cases_found,
            "evaluation_report_discloses_no_ground_truth": no_ground_truth_disclosed,
            "overlap_matrix_generated": len(overlap_rows) == 6,
        }

        final_status = "PASS" if all(checks.values()) else "REVIEW_REQUIRED"

        final_report = {
            "project": "Binance Market Intelligence",
            "phase": "Phase 5 — ML training, anomaly detection and evaluation",
            "final_status": final_status,
            "read_only_validation": True,
            "prepared_delta": config["prepared_delta_path"],
            "scored_delta": config["scored_delta_path"],
            "prepared_rows": prepared_rows,
            "scored_rows": scored_rows,
            "row_count_match": row_count_match,
            "duplicate_scored_symbol_timestamp_groups": duplicate_key_groups,
            "required_evidence_file_checks": evidence_file_checks,
            "symbol_split_counts": group_counts,
            "score_finiteness_checks": score_checks,
            "model_artifacts": artifact_results,
            "top_anomaly_window_audit": window_audit,
            "historical_case_study_rows": event_case_rows,
            "overlap_group_count": len(overlap_rows),
            "ground_truth_available": False,
            "supervised_metrics_claimed": False,
            "checks": checks,
            "outputs": [
                "docs/anomaly_detection/phase5_final_validation.json",
                "docs/anomaly_detection/phase5_final_validation.csv",
                "docs/anomaly_detection/alert_overlap_matrix.csv",
                "docs/anomaly_detection/top_anomaly_windows.csv",
                "docs/anomaly_detection/top_anomaly_window_summary.csv",
            ],
            "interpretation": (
                "PASS means the technical and temporal validation checks in this "
                "script passed. It does not establish supervised accuracy, "
                "precision, recall, F1, or prove that every anomaly is a real-world incident."
            ),
        }

        write_json(report_dir / "phase5_final_validation.json", final_report)
        write_csv(
            report_dir / "phase5_final_validation.csv",
            [{"check": name, "passed": passed} for name, passed in checks.items()]
            + [{"check": "FINAL_STATUS", "passed": final_status == "PASS"}],
        )

        print("\n===== FINAL CHECKS =====")
        for name, passed in checks.items():
            print(f"{name}: {'PASS' if passed else 'REVIEW REQUIRED'}")

        print("\n===== DATASET COUNTS =====")
        print(f"Prepared rows: {prepared_rows:,}")
        print(f"Scored rows:   {scored_rows:,}")
        print(f"Top anomaly events inspected: {window_audit['top_anomaly_events_selected']}")
        print(f"Complete 11-minute windows: {window_audit['complete_11_minute_windows']}")
        print(f"Incomplete windows: {window_audit['incomplete_windows']}")

        print("\n===== MODEL ARTIFACTS =====")
        for item in artifact_results:
            print(
                f"{item['symbol']}: exists={item['exists']}, "
                f"loadable={item['loadable']}, "
                f"size={item['size_bytes']:,} bytes"
            )

        print(f"\nPHASE5_FINAL_STATUS={final_status}")
        print(f"Final report: {report_dir / 'phase5_final_validation.json'}")
        print(f"Window detail: {report_dir / 'top_anomaly_windows.csv'}")
        print(f"Window summary: {report_dir / 'top_anomaly_window_summary.csv'}")

        if final_status != "PASS":
            raise RuntimeError(
                "Phase 5 final validation requires review. "
                "Open phase5_final_validation.json and inspect failed checks."
            )

        print("\nPHASE5_FINAL_VALIDATION_COMPLETED")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
