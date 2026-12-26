#!/usr/bin/env python3
"""Phase 5: train, score, compare and evaluate unsupervised detectors."""

from __future__ import annotations

import csv
import hashlib
import json
import sys
from pathlib import Path

import joblib
import numpy as np
from pyspark.sql import Row, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, StructField, StructType,
)
from sklearn.cluster import MiniBatchKMeans
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import RobustScaler

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from machine_learning.common.metrics import classification_metrics  # noqa: E402
from machine_learning.features.contract import ML_FEATURES  # noqa: E402

CONFIG_PATH = ROOT / "config" / "anomaly_detection.json"
EVENTS = [
    {"label": "2026-01-24 13:59 UTC", "symbol": "BTCUSDT",
     "timestamp_us": 1769263140000000},
    {"label": "2026-01-11 08:56 UTC", "symbol": "BTCUSDT",
     "timestamp_us": 1768121760000000},
]


def load_config():
    with CONFIG_PATH.open(encoding="utf-8") as handle:
        return json.load(handle)


def write_csv(path: Path, rows: list[dict]):
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        return
    fieldnames = list(dict.fromkeys(
        key for row in rows for key in row.keys()
    ))
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def sample_to_numpy(df, columns, max_rows, fraction, seed):
    sample = (
        df.select(*columns)
        .sample(withReplacement=False, fraction=fraction, seed=seed)
        .limit(max_rows)
        .toPandas()
    )
    if len(sample) < 1000:
        sample = df.select(*columns).limit(max_rows).toPandas()
    if len(sample) < 1000:
        raise RuntimeError(
            f"Insufficient rows for model fitting/calibration: {len(sample)}"
        )
    return sample.to_numpy(dtype=np.float64, copy=True)


def score_batch(rows, bundle, source_columns):
    matrix = np.asarray(
        [[float(row[column]) for column in ML_FEATURES] for row in rows],
        dtype=np.float64,
    )
    scaled = bundle["scaler"].transform(matrix)
    iforest_scores = -bundle["isolation_forest"].score_samples(scaled)
    kmeans_scores = bundle["kmeans"].transform(scaled).min(axis=1)

    if_threshold = float(bundle["iforest_threshold"])
    km_threshold = float(bundle["kmeans_threshold"])

    for index, row in enumerate(rows):
        yield (
            tuple(row[column] for column in source_columns)
            + (
                float(iforest_scores[index]),
                int(iforest_scores[index] >= if_threshold),
                float(kmeans_scores[index]),
                int(kmeans_scores[index] >= km_threshold),
            )
        )


def make_partition_scorer(broadcast_bundle, source_columns, batch_size):
    def score_partition(iterator):
        bundle = broadcast_bundle.value
        batch = []
        for row in iterator:
            batch.append(row)
            if len(batch) >= batch_size:
                yield from score_batch(batch, bundle, source_columns)
                batch = []
        if batch:
            yield from score_batch(batch, bundle, source_columns)
    return score_partition


def fit_symbol_models(spark, prepared, symbol, config, model_dir):
    train = prepared.filter(
        (F.col("symbol") == symbol)
        & (F.col("split") == "train")
        & (F.col("case_study_exclusion") == 0)
    )
    bounds = train.agg(
        F.min("open_time_us").alias("min_us"),
        F.max("open_time_us").alias("max_us"),
    ).first()
    if bounds["min_us"] is None or bounds["max_us"] is None:
        raise RuntimeError(f"No training data for {symbol}")

    fit_fraction = float(config["model_fit_fraction_of_train"])
    fit_cut = int(
        bounds["min_us"]
        + (bounds["max_us"] - bounds["min_us"] + 1) * fit_fraction
    )
    fit_df = train.filter(F.col("open_time_us") < fit_cut)
    calibration_df = train.filter(F.col("open_time_us") >= fit_cut)

    fit_matrix = sample_to_numpy(
        fit_df, ML_FEATURES,
        int(config["max_fit_sample_per_symbol"]), 0.25,
        int(config["random_seed"]),
    )
    calibration_matrix = sample_to_numpy(
        calibration_df, ML_FEATURES,
        int(config["max_calibration_sample_per_symbol"]), 0.35,
        int(config["random_seed"]) + 1,
    )

    scaler = RobustScaler(quantile_range=(10.0, 90.0))
    fit_scaled = scaler.fit_transform(fit_matrix)
    calibration_scaled = scaler.transform(calibration_matrix)

    if_cfg = config["isolation_forest"]
    isolation_forest = IsolationForest(
        n_estimators=int(if_cfg["n_estimators"]),
        max_samples=min(int(if_cfg["max_samples"]), len(fit_scaled)),
        contamination=if_cfg["contamination"],
        n_jobs=int(if_cfg["n_jobs"]),
        random_state=int(config["random_seed"]),
    )
    isolation_forest.fit(fit_scaled)

    km_cfg = config["minibatch_kmeans"]
    cluster_count = min(int(km_cfg["n_clusters"]), len(fit_scaled))
    kmeans = MiniBatchKMeans(
        n_clusters=cluster_count,
        batch_size=int(km_cfg["batch_size"]),
        max_iter=int(km_cfg["max_iter"]),
        n_init=int(km_cfg["n_init"]),
        random_state=int(config["random_seed"]),
    )
    kmeans.fit(fit_scaled)

    # Calibrate thresholds on a later chronological slice of the TRAIN period,
    # not on the model-fit sample and never on validation/test.
    if_calibration_scores = -isolation_forest.score_samples(calibration_scaled)
    km_calibration_scores = kmeans.transform(calibration_scaled).min(axis=1)
    quantile = float(config["model_threshold_quantile"])

    bundle = {
        "symbol": symbol,
        "feature_columns": ML_FEATURES,
        "scaler": scaler,
        "isolation_forest": isolation_forest,
        "kmeans": kmeans,
        "iforest_threshold": float(np.quantile(if_calibration_scores, quantile)),
        "kmeans_threshold": float(np.quantile(km_calibration_scores, quantile)),
        "threshold_quantile": quantile,
        "fit_cutoff_us": fit_cut,
        "fit_sample_rows": int(len(fit_matrix)),
        "calibration_sample_rows": int(len(calibration_matrix)),
        "random_seed": int(config["random_seed"]),
    }

    # Stored with every live score, so that results of two trainings never mix.
    identity = json.dumps([symbol, ML_FEATURES, fit_cut, bundle["iforest_threshold"], bundle["kmeans_threshold"]])
    bundle["model_version"] = f"{len(ML_FEATURES)}v-" + hashlib.sha256(identity.encode()).hexdigest()[:8]

    model_dir.mkdir(parents=True, exist_ok=True)
    model_path = model_dir / f"{symbol.lower()}_anomaly_models.joblib"
    joblib.dump(bundle, model_path)

    print(
        f"{symbol}: fit={len(fit_matrix):,}, "
        f"calibration={len(calibration_matrix):,}, "
        f"IF threshold={bundle['iforest_threshold']:.8f}, "
        f"KMeans threshold={bundle['kmeans_threshold']:.8f}"
    )
    return bundle, model_path.relative_to(ROOT).as_posix()


def score_all_symbols(spark, prepared, bundles, config, scored_path):
    source_columns = prepared.columns
    scored_schema = StructType(
        prepared.schema.fields + [
            StructField("iforest_score", DoubleType(), nullable=False),
            StructField("iforest_alert", IntegerType(), nullable=False),
            StructField("kmeans_distance_score", DoubleType(), nullable=False),
            StructField("kmeans_alert", IntegerType(), nullable=False),
        ]
    )

    scored_parts = []
    broadcasts = []
    for symbol, bundle in bundles.items():
        broadcast_bundle = spark.sparkContext.broadcast(bundle)
        broadcasts.append(broadcast_bundle)

        symbol_df = prepared.filter(F.col("symbol") == symbol)
        scorer = make_partition_scorer(
            broadcast_bundle,
            source_columns,
            int(config["score_batch_size"]),
        )
        scored_rdd = symbol_df.rdd.mapPartitions(scorer)
        scored_parts.append(
            spark.createDataFrame(scored_rdd, schema=scored_schema)
        )

    combined = scored_parts[0]
    for part in scored_parts[1:]:
        combined = combined.unionByName(part)

    (
        combined
        .repartition(8, "symbol", "split")
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("symbol", "split")
        .save(scored_path)
    )
    for broadcast in broadcasts:
        broadcast.destroy()
    return spark.read.format("delta").load(scored_path)


def evaluate_against_market_events(scored, quantile):
    """Accuracy, precision, recall and F1 against an observable market reference.

    No human labels exist. The reference is a real, exceptionally agitated minute:
    its price range (high - low) / open reaches the given quantile of the TRAIN
    split of its market. No detector receives high or low as an input. This
    measures agreement with large observed moves, not a ground truth of anomalies.
    """
    amplitude = (F.col("high") - F.col("low")) / F.col("open")
    limits = {
        row["symbol"]: row["limit"]
        for row in scored.filter(F.col("split") == "train").groupBy("symbol")
        .agg(F.expr(f"percentile((high - low) / open, {quantile})").alias("limit")).collect()
    }
    reference = F.lit(False)
    for symbol, limit in limits.items():
        reference = reference | ((F.col("symbol") == symbol) & (amplitude >= limit))
    rows = scored.filter(F.col("split") != "train").withColumn("_reference", reference)
    detectors = {"zscore_rule": "rule_alert", "isolation_forest": "iforest_alert",
                 "minibatch_kmeans": "kmeans_alert"}
    totals = [F.count("*").alias("rows"), F.count_if("_reference").alias("positives")]
    for name, column in detectors.items():
        alert = F.col(column) == 1
        totals += [F.count_if(alert & F.col("_reference")).alias(f"{name}_tp"),
                   F.count_if(alert & ~F.col("_reference")).alias(f"{name}_fp")]
    results = []
    for row in rows.groupBy("symbol", "split").agg(*totals).orderBy("symbol", "split").collect():
        for name in detectors:
            tp = row[f"{name}_tp"]
            counts = dict(rows=row["rows"], positives=row["positives"], tp=tp,
                          fp=row[f"{name}_fp"], fn=row["positives"] - tp)
            results.append({"symbol": row["symbol"], "split": row["split"], "model": name,
                            **classification_metrics(counts)})
    return {"reference": "(high - low) / open >= training quantile, per market",
            "reference_quantile": quantile, "reference_limits": limits,
            "human_labels": False, "results": results}


def build_evaluation(scored, config, report_dir):
    splits = ["validation", "test"]
    summary_rows = []
    for split in splits:
        rows = (
            scored.filter(F.col("split") == split)
            .groupBy("symbol")
            .agg(
                F.count("*").alias("row_count"),
                F.sum("rule_alert").alias("rule_alerts"),
                F.sum("iforest_alert").alias("iforest_alerts"),
                F.sum("kmeans_alert").alias("kmeans_alerts"),
                F.avg("iforest_score").alias("mean_iforest_score"),
                F.avg("kmeans_distance_score").alias("mean_kmeans_distance"),
            )
            .orderBy("symbol")
            .collect()
        )
        for row in rows:
            record = row.asDict()
            count = int(record["row_count"])
            for model, key in [
                ("rule", "rule_alerts"),
                ("isolation_forest", "iforest_alerts"),
                ("minibatch_kmeans", "kmeans_alerts"),
            ]:
                alerts = int(record[key] or 0)
                summary_rows.append({
                    "split": split,
                    "symbol": record["symbol"],
                    "model": model,
                    "row_count": count,
                    "alert_count": alerts,
                    "alert_rate": alerts / count if count else 0.0,
                })

    write_csv(report_dir / "model_comparison.csv", summary_rows)

    # Model agreement is a useful unsupervised diagnostic, not a substitute
    # for precision/recall against labels.
    overlap_rows = []
    test = scored.filter(F.col("split") == "test")
    for row in test.groupBy("symbol").agg(
        F.sum(
            F.when((F.col("rule_alert") == 1) & (F.col("iforest_alert") == 1), 1)
            .otherwise(0)
        ).alias("rule_if_intersection"),
        F.sum(
            F.when((F.col("rule_alert") == 1) | (F.col("iforest_alert") == 1), 1)
            .otherwise(0)
        ).alias("rule_if_union"),
        F.sum(
            F.when((F.col("rule_alert") == 1) & (F.col("kmeans_alert") == 1), 1)
            .otherwise(0)
        ).alias("rule_km_intersection"),
        F.sum(
            F.when((F.col("rule_alert") == 1) | (F.col("kmeans_alert") == 1), 1)
            .otherwise(0)
        ).alias("rule_km_union"),
        F.sum(
            F.when((F.col("iforest_alert") == 1) & (F.col("kmeans_alert") == 1), 1)
            .otherwise(0)
        ).alias("if_km_intersection"),
        F.sum(
            F.when((F.col("iforest_alert") == 1) | (F.col("kmeans_alert") == 1), 1)
            .otherwise(0)
        ).alias("if_km_union"),
    ).collect():
        values = row.asDict()
        for label, intersection_key, union_key in [
            ("rule_vs_isolation_forest", "rule_if_intersection", "rule_if_union"),
            ("rule_vs_kmeans", "rule_km_intersection", "rule_km_union"),
            ("isolation_forest_vs_kmeans", "if_km_intersection", "if_km_union"),
        ]:
            intersection = int(values[intersection_key] or 0)
            union = int(values[union_key] or 0)
            overlap_rows.append({
                "symbol": values["symbol"],
                "comparison": label,
                "intersection_count": intersection,
                "union_count": union,
                "jaccard": intersection / union if union else None,
            })
    write_csv(report_dir / "model_overlap_test.csv", overlap_rows)

    # Save the top 50 candidates per symbol and detector from the held-out test.
    top_parts = []
    for model_name, score_column in [
        ("rule", "rule_score"),
        ("isolation_forest", "iforest_score"),
        ("minibatch_kmeans", "kmeans_distance_score"),
    ]:
        ranking = Window.partitionBy("symbol").orderBy(
            F.col(score_column).desc(), F.col("open_time_us").asc()
        )
        alert_column = {
            "rule": "rule_alert",
            "isolation_forest": "iforest_alert",
            "minibatch_kmeans": "kmeans_alert",
        }[model_name]
        part = (
            test.filter(F.col(alert_column) == 1)
            .withColumn("rank", F.row_number().over(ranking))
            .filter(F.col("rank") <= 50)
            .withColumn("model", F.lit(model_name))
            .withColumnRenamed(score_column, "anomaly_score")
            .select(
                "symbol", "split", "model", "rank", "anomaly_score",
                "open_time", "open_time_us", "close", "log_return_1m",
                "base_volume", "trade_count", "rule_alert",
                "iforest_alert", "kmeans_alert",
            )
        )
        top_parts.append(part)
    top = top_parts[0]
    for part in top_parts[1:]:
        top = top.unionByName(part)
    top.orderBy("symbol", "model", "rank").toPandas().to_csv(
        report_dir / "top_anomalies_test.csv", index=False
    )

    event_rows = []
    for event in [
        {"label": "2026-01-24 13:59 UTC", "symbol": "BTCUSDT",
         "timestamp_us": 1769263140000000},
        {"label": "2026-01-11 08:56 UTC", "symbol": "BTCUSDT",
         "timestamp_us": 1768121760000000},
    ]:
        matches = (
            scored.filter(
                (F.col("symbol") == event["symbol"])
                & (F.col("open_time_us") == event["timestamp_us"])
            )
            .select(
                "symbol", "open_time", "split", "rule_score", "rule_alert",
                "iforest_score", "iforest_alert",
                "kmeans_distance_score", "kmeans_alert",
                "case_study_exclusion",
                "return_zscore_60m", "volume_zscore_15m",
                "volume_zscore_60m", "trades_zscore_15m",
                "trades_zscore_60m",
            )
            .limit(1).collect()
        )
        if matches:
            record = matches[0].asDict()
            record["event"] = event["label"]
            record["event_found_in_prepared_dataset"] = True
        else:
            record = {
                "event": event["label"],
                "symbol": event["symbol"],
                "event_found_in_prepared_dataset": False,
            }
        event_rows.append(record)
    write_csv(report_dir / "event_model_case_study.csv", event_rows)

    # Score distributions and threshold rates are reported without labelled
    # classification metrics. Test remains untouched during model fitting.
    test_score_rows = []
    for symbol in config["symbols"]:
        subset = test.filter(F.col("symbol") == symbol)
        for score_name in ["iforest_score", "kmeans_distance_score"]:
            # A rank tolerance of 0.001 can make p99.9 equal the maximum.
            # The held-out sample is small enough to use exact ranks.
            quantiles = subset.approxQuantile(
                score_name, [0.50, 0.95, 0.99, 0.995, 0.999], 0.0
            )
            test_score_rows.append({
                "symbol": symbol,
                "score": score_name,
                "p50": quantiles[0] if len(quantiles) > 0 else None,
                "p95": quantiles[1] if len(quantiles) > 1 else None,
                "p99": quantiles[2] if len(quantiles) > 2 else None,
                "p995": quantiles[3] if len(quantiles) > 3 else None,
                "p999": quantiles[4] if len(quantiles) > 4 else None,
            })
    write_csv(report_dir / "test_score_distributions.csv", test_score_rows)

    return summary_rows, overlap_rows, event_rows, test_score_rows


def main():
    config = load_config()
    report_dir = ROOT / config["report_dir"]
    model_dir = ROOT / config["model_dir"]
    report_dir.mkdir(parents=True, exist_ok=True)
    model_dir.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .appName("BinancePhase5UnsupervisedAnomalyDetection")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print("=" * 72)
        print("PHASE 5 — UNSUPERVISED ANOMALY DETECTION AND EVALUATION")
        print("=" * 72)

        prepared = spark.read.format("delta").load(config["prepared_delta_path"])
        required = {
            "symbol", "split", "open_time_us", "open_time",
            "rule_score", "rule_alert", "case_study_event",
            "case_study_exclusion", *ML_FEATURES,
        }
        missing = sorted(required - set(prepared.columns))
        if missing:
            raise RuntimeError("Prepared dataset is missing: " + ", ".join(missing))

        bundles = {}
        model_paths = {}
        threshold_rows = []
        for symbol in config["symbols"]:
            bundle, model_path = fit_symbol_models(
                spark, prepared, symbol, config, model_dir
            )
            bundles[symbol] = bundle
            model_paths[symbol] = model_path
            threshold_rows.append({
                "symbol": symbol,
                "threshold_quantile": bundle["threshold_quantile"],
                "iforest_threshold": bundle["iforest_threshold"],
                "kmeans_distance_threshold": bundle["kmeans_threshold"],
                "fit_sample_rows": bundle["fit_sample_rows"],
                "calibration_sample_rows": bundle["calibration_sample_rows"],
                "fit_cutoff_us": bundle["fit_cutoff_us"],
                "model_version": bundle["model_version"],
                "model_artifact": model_path,
            })

        with (report_dir / "model_thresholds.json").open(
            "w", encoding="utf-8"
        ) as handle:
            json.dump(threshold_rows, handle, indent=2)

        scored_path = config["scored_delta_path"]
        scored = score_all_symbols(
            spark, prepared, bundles, config, scored_path
        )
        scored_rows = scored.count()
        prepared_rows = prepared.count()
        if scored_rows != prepared_rows:
            raise RuntimeError(
                f"Scoring row-count mismatch: {scored_rows} != {prepared_rows}"
            )

        summary_rows, overlap_rows, event_rows, score_rows = build_evaluation(
            scored, config, report_dir
        )

        reference = evaluate_against_market_events(
            scored, float(config["model_threshold_quantile"])
        )
        write_csv(report_dir / "reference_evaluation.csv", reference["results"])

        report = {
            "phase": "Phase 5 — machine learning and evaluation",
            "prepared_dataset": config["prepared_delta_path"],
            "scored_dataset": scored_path,
            "scored_rows": scored_rows,
            "model_artifacts": model_paths,
            "models": [
                "Transparent rolling-Z-score composite rule baseline",
                "Isolation Forest (per-symbol, unsupervised)",
                "MiniBatch K-Means distance (per-symbol, unsupervised)",
            ],
            "chronological_protocol": (
                "Train/validation/test = 70/15/15 by timestamp per symbol. "
                "Within the train period, models fit on the first 80%; "
                "score thresholds are calibrated on the later 20%."
            ),
            "model_threshold_quantile": config["model_threshold_quantile"],
            "test_score_quantile_relative_error": 0.0,
            "evaluation": {
                "validation_and_test_alert_rates": summary_rows,
                "test_model_overlap_jaccard": overlap_rows,
                "test_score_distributions": score_rows,
                "real_event_case_studies": event_rows,
            },
            "evaluation_against_market_reference": reference,
            "ground_truth_available": False,
            "known_event_case_studies_are_independent_test_cases": False,
            "known_event_case_study_note": (
                "The two January events fall inside the chronological train "
                "period. Their +/-5-minute neighbourhoods are excluded from "
                "model fitting and threshold calibration, and the rows are "
                "scored for retrospective case-study review. They are not "
                "independent held-out test examples."
            ),
            "interpretation": (
                "This is an unsupervised study without human anomaly labels. "
                "Accuracy, precision, recall and F1 are measured against an "
                "observable market reference (exceptional price range), not "
                "against a ground truth. An alert outside the reference can "
                "still be a real volume or activity anomaly."
            ),
        }
        with (report_dir / "phase5_evaluation_report.json").open(
            "w", encoding="utf-8"
        ) as handle:
            json.dump(report, handle, indent=2, default=str)

        print(f"Prepared rows: {prepared_rows:,}")
        print(f"Scored rows: {scored_rows:,}")
        print(f"Scored Delta: {scored_path}")
        print(f"Reports: {report_dir}")
        print("PHASE5_TRAINING_AND_EVALUATION_COMPLETED")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
