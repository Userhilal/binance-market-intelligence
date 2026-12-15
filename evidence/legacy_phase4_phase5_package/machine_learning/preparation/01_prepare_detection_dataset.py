#!/usr/bin/env python3
"""Phase 4: prepare leakage-safe, chronological datasets for anomaly detection."""

from __future__ import annotations

import csv
import json
from functools import reduce
from operator import and_
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = ROOT / "config" / "anomaly_detection.json"

# Do not feed the unstable 5m/15m return Z-scores to the models.
# Their very small rolling standard deviations can create enormous values.
BASE_FEATURES = [
    "log_return_1m",
    "abs_log_return",
    "volume_change_1m",
    "trades_change_1m",
    "taker_buy_ratio",
    "hour_sin",
    "hour_cos",
    "volatility_5m",
    "volatility_15m",
    "volatility_60m",
    "return_zscore_60m",
    "volume_zscore_5m",
    "volume_zscore_15m",
    "volume_zscore_60m",
    "trades_zscore_5m",
    "trades_zscore_15m",
    "trades_zscore_60m",
]
SIGNED_LOG_FEATURES = {
    "volume_change_1m", "trades_change_1m", "return_zscore_60m",
    "volume_zscore_5m", "volume_zscore_15m", "volume_zscore_60m",
    "trades_zscore_5m", "trades_zscore_15m", "trades_zscore_60m",
}
ML_FEATURES = [f"ml__{name}" for name in BASE_FEATURES]
MINUTE_US = 60_000_000
EVENT_TIMESTAMPS = [
    1769263140000000,  # 2026-01-24 13:59:00 UTC
    1768121760000000,  # 2026-01-11 08:56:00 UTC
]


def load_config():
    with CONFIG_PATH.open(encoding="utf-8") as handle:
        return json.load(handle)


def write_csv(path: Path, rows: list[dict]):
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        return
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def main():
    config = load_config()
    report_dir = Path(config["report_dir"])
    report_dir.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("BinancePhase4DetectionDatasetPreparation")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print("=" * 72)
        print("PHASE 4 — PREPARE ANOMALY DETECTION DATASETS")
        print("=" * 72)

        source = spark.read.format("delta").load(config["feature_delta_path"])
        required = {
            "symbol", "open_time_us", "open_time", "close", "base_volume",
            "trade_count", "quote_volume", "taker_buy_ratio",
            *BASE_FEATURES,
        }
        missing = sorted(required - set(source.columns))
        if missing:
            raise RuntimeError("Missing feature columns: " + ", ".join(missing))

        input_rows = source.count()
        source = source.filter(F.col("symbol").isin(config["symbols"]))

        # Strict finite/non-null policy: no zero-fill or synthetic imputation.
        valid_expressions = []
        for column in BASE_FEATURES:
            numeric = F.col(column).cast("double")
            valid_expressions.append(
                numeric.isNotNull()
                & ~F.isnan(numeric)
                & ~numeric.isin(float("inf"), float("-inf"))
            )
        valid_condition = reduce(and_, valid_expressions)
        prepared = source.filter(valid_condition)

        # Robustly compress heavy-tailed ratios and Z-scores. The original
        # source columns are retained for interpretation and audit.
        for column in BASE_FEATURES:
            value = F.col(column).cast("double")
            if column in SIGNED_LOG_FEATURES:
                transformed = F.signum(value) * F.log1p(F.abs(value))
            else:
                transformed = value
            prepared = prepared.withColumn(f"ml__{column}", transformed)

        z_threshold = float(config["rule_zscore_threshold"])
        extreme_threshold = float(config["extreme_price_zscore_threshold"])

        price_strength = F.abs(F.col("return_zscore_60m"))
        volume_strength = F.greatest(
            F.col("volume_zscore_15m"), F.col("volume_zscore_60m")
        )
        activity_strength = F.greatest(
            F.col("trades_zscore_15m"), F.col("trades_zscore_60m")
        )

        prepared = (
            prepared
            .withColumn(
                "rule_price_signal",
                (price_strength >= z_threshold).cast("int"),
            )
            .withColumn(
                "rule_volume_signal",
                (volume_strength >= z_threshold).cast("int"),
            )
            .withColumn(
                "rule_activity_signal",
                (activity_strength >= z_threshold).cast("int"),
            )
            .withColumn(
                "rule_score",
                F.col("rule_price_signal")
                + F.col("rule_volume_signal")
                + F.col("rule_activity_signal"),
            )
            .withColumn(
                "rule_alert",
                (
                    (F.col("rule_score") >= 2)
                    | (price_strength >= extreme_threshold)
                ).cast("int"),
            )
            .withColumn(
                "case_study_event",
                F.col("open_time_us").isin(EVENT_TIMESTAMPS).cast("int"),
            )
            .withColumn(
                "case_study_exclusion",
                F.when(
                    reduce(
                        lambda left, right: left | right,
                        [
                            F.abs(F.col("open_time_us") - F.lit(event_us))
                            <= F.lit(5 * MINUTE_US)
                            for event_us in EVENT_TIMESTAMPS
                        ],
                    ),
                    1,
                ).otherwise(0),
            )
        )

        # Sensitivity table for the transparent rule baseline. These
        # thresholds are diagnostics; 4.0 remains the configured default.
        # Chronological split independently within each symbol.
        bounds = prepared.groupBy("symbol").agg(
            F.min("open_time_us").alias("_min_us"),
            F.max("open_time_us").alias("_max_us"),
        )
        prepared = prepared.join(bounds, on="symbol", how="inner")
        duration = F.col("_max_us") - F.col("_min_us") + F.lit(MINUTE_US)
        train_fraction = float(config["train_fraction"])
        validation_fraction = float(config["validation_fraction"])
        train_cut = F.col("_min_us") + (duration * F.lit(train_fraction)).cast("long")
        validation_cut = F.col("_min_us") + (
            duration * F.lit(train_fraction + validation_fraction)
        ).cast("long")

        prepared = (
            prepared
            .withColumn("train_cutoff_us", train_cut)
            .withColumn("validation_cutoff_us", validation_cut)
            .withColumn(
                "split",
                F.when(F.col("open_time_us") < F.col("train_cutoff_us"), "train")
                .when(
                    F.col("open_time_us") < F.col("validation_cutoff_us"),
                    "validation",
                )
                .otherwise("test"),
            )
            .drop("_min_us", "_max_us")
        )

        retained_rows = prepared.count()
        summary = (
            prepared.groupBy("symbol", "split")
            .agg(
                F.count("*").alias("row_count"),
                F.sum("rule_alert").alias("rule_alert_count"),
                F.sum("case_study_event").alias("case_study_event_count"),
                F.min("open_time").alias("first_timestamp"),
                F.max("open_time").alias("last_timestamp"),
            )
            .orderBy("symbol", "split")
            .collect()
        )
        summary_rows = [row.asDict() for row in summary]
        write_csv(report_dir / "detection_dataset_summary.csv", summary_rows)

        sensitivity_rows = []
        for candidate_threshold in (3.0, 4.0, 5.0, 6.0):
            candidate_price = F.abs(F.col("return_zscore_60m")) >= candidate_threshold
            candidate_volume = F.greatest(
                F.col("volume_zscore_15m"), F.col("volume_zscore_60m")
            ) >= candidate_threshold
            candidate_activity = F.greatest(
                F.col("trades_zscore_15m"), F.col("trades_zscore_60m")
            ) >= candidate_threshold
            candidate_alert = (
                (
                    candidate_price.cast("int")
                    + candidate_volume.cast("int")
                    + candidate_activity.cast("int")
                ) >= 2
            ) | (
                F.abs(F.col("return_zscore_60m"))
                >= extreme_threshold
            )
            sensitivity = (
                prepared.groupBy("symbol", "split")
                .agg(
                    F.count("*").alias("row_count"),
                    F.sum(candidate_alert.cast("int")).alias("candidate_alerts"),
                )
                .collect()
            )
            for row in sensitivity:
                record = row.asDict()
                record["zscore_threshold"] = candidate_threshold
                record["alert_rate"] = (
                    int(record["candidate_alerts"] or 0)
                    / int(record["row_count"])
                    if int(record["row_count"]) else 0.0
                )
                sensitivity_rows.append(record)
        write_csv(
            report_dir / "threshold_sensitivity.csv",
            sensitivity_rows,
        )

        output_path = config["prepared_delta_path"]
        (
            prepared
            .repartition(8, "symbol", "split")
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .partitionBy("symbol", "split")
            .save(output_path)
        )

        audit = {
            "phase": "Phase 4 — anomaly detection preparation",
            "source_delta": config["feature_delta_path"],
            "prepared_delta": output_path,
            "input_rows": input_rows,
            "retained_rows": retained_rows,
            "excluded_rows_for_missing_or_non_finite_model_features":
                input_rows - retained_rows,
            "symbols": config["symbols"],
            "model_input_feature_count": len(BASE_FEATURES),
            "model_input_features": BASE_FEATURES,
            "transformed_model_feature_columns": ML_FEATURES,
            "transformation": (
                "Signed log1p for heavy-tailed volume/trade changes and "
                "Z-score inputs; remaining numeric features retained."
            ),
            "missing_value_policy": (
                "Rows with any missing or non-finite selected model feature "
                "are excluded. No synthetic values and no zero imputation."
            ),
            "chronological_split": {
                "train_fraction": train_fraction,
                "validation_fraction": validation_fraction,
                "test_fraction": 1.0 - train_fraction - validation_fraction,
                "split_is_per_symbol": True,
            },
            "case_study_policy": {
                "event_rows_marked": EVENT_TIMESTAMPS,
                "exclusion_window_minutes_each_side": 5,
                "excluded_from_model_fit_and_calibration": True,
                "still_scored_for_historical_case_study": True,
            },
            "rule_policy": {
                "zscore_threshold": z_threshold,
                "extreme_price_zscore_threshold": extreme_threshold,
                "price_signal": "abs(return_zscore_60m) >= threshold",
                "volume_signal": (
                    "max(volume_zscore_15m, volume_zscore_60m) >= threshold"
                ),
                "activity_signal": (
                    "max(trades_zscore_15m, trades_zscore_60m) >= threshold"
                ),
                "alert": (
                    "at least two signal families, OR extreme 60m price "
                    "Z-score override"
                ),
                "return_zscore_5m_excluded": True,
                "return_zscore_15m_excluded_from_model_inputs": True,
            },
            "split_summary": summary_rows,
            "threshold_sensitivity_report": (
                "docs/anomaly_detection/threshold_sensitivity.csv"
            ),
            "ground_truth_note": (
                "rule_alert is a transparent heuristic baseline, not a "
                "ground-truth label and not a supervised training target."
            ),
        }
        with (report_dir / "phase4_preparation_audit.json").open(
            "w", encoding="utf-8"
        ) as handle:
            json.dump(audit, handle, indent=2, default=str)

        print(f"Input rows: {input_rows:,}")
        print(f"Retained rows: {retained_rows:,}")
        print(f"Excluded rows: {input_rows - retained_rows:,}")
        print(f"Prepared Delta: {output_path}")
        print("PHASE4_DATASET_PREPARATION_COMPLETED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
