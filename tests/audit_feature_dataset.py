from pathlib import Path
from datetime import datetime, timezone
import json

from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder
    .appName("ExhaustiveFeatureAudit")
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

path = "/home/jovyan/lakehouse/silver/market_features"

features = [
    "simple_return_1m",
    "log_return_1m",
    "abs_log_return",
    "volume_change_1m",
    "trades_change_1m",
    "taker_buy_ratio",
    "hour_utc",
    "hour_sin",
    "hour_cos",
]

for n in (5, 15, 60):
    features.extend([
        f"volatility_{n}m",
        f"return_zscore_{n}m",
        f"volume_zscore_{n}m",
        f"trades_zscore_{n}m",
    ])

try:
    df = spark.read.format("delta").load(path)

    missing = [
        c for c in ["symbol", "open_time_us"] + features
        if c not in df.columns
    ]

    if missing:
        raise ValueError(f"Missing columns: {missing}")

    row_count = df.count()

    symbols = {
        r["symbol"]: r["count"]
        for r in df.groupBy("symbol").count().collect()
    }

    duplicate_keys = (
        df.groupBy("symbol", "open_time_us")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    null_keys = df.filter(
        F.col("symbol").isNull()
        | F.col("open_time_us").isNull()
    ).count()

    metrics = []

    for c in features:
        metrics.extend([
            F.sum(F.when(F.col(c).isNull(), 1).otherwise(0))
                .alias(f"{c}_null"),
            F.sum(F.when(F.isnan(c), 1).otherwise(0))
                .alias(f"{c}_nan"),
            F.sum(F.when(F.col(c) == float("inf"), 1).otherwise(0))
                .alias(f"{c}_posinf"),
            F.sum(F.when(F.col(c) == float("-inf"), 1).otherwise(0))
                .alias(f"{c}_neginf"),
        ])

    result = df.agg(*metrics).first().asDict()

    nulls = {}
    invalid = {}

    for c in features:
        nulls[c] = int(result[f"{c}_null"] or 0)
        invalid[c] = sum(
            int(result[f"{c}_{suffix}"] or 0)
            for suffix in ("nan", "posinf", "neginf")
        )

    start = int(datetime(
        2025, 12, 1, tzinfo=timezone.utc
    ).timestamp() * 1_000_000)

    end = int(datetime(
        2026, 11, 30, 23, 59, tzinfo=timezone.utc
    ).timestamp() * 1_000_000)

    ranges = {
        r["symbol"]: {
            "min": r["min_time"],
            "max": r["max_time"]
        }
        for r in df.groupBy("symbol").agg(
            F.min("open_time_us").alias("min_time"),
            F.max("open_time_us").alias("max_time")
        ).collect()
    }

    bad_alignment = df.filter(
        F.pmod(F.col("open_time_us"), F.lit(60_000_000)) != 0
    ).count()

    bad_hour = df.filter(
        F.col("hour_utc").isNull()
        | (F.col("hour_utc") < 0)
        | (F.col("hour_utc") > 23)
    ).count()

    bad_ratio = df.filter(
        F.col("taker_buy_ratio").isNotNull()
        & (
            (F.col("taker_buy_ratio") < 0)
            | (F.col("taker_buy_ratio") > 1)
        )
    ).count()

    bad_volatility = df.filter(
        (F.col("volatility_5m") < 0)
        | (F.col("volatility_15m") < 0)
        | (F.col("volatility_60m") < 0)
    ).count()

    checks = {
        "feature_columns": len(features) == 21 and not missing,
        "total_rows": row_count == 1051200,
        "symbol_counts": symbols == {
            "BTCUSDT": 525600,
            "ETHUSDT": 525600
        },
        "unique_keys": duplicate_keys == 0,
        "non_null_keys": null_keys == 0,
        "timestamp_alignment": bad_alignment == 0,
        "hour_range": bad_hour == 0,
        "taker_buy_ratio_range": bad_ratio == 0,
        "nonnegative_volatility": bad_volatility == 0,
        "no_invalid_numeric_values": sum(invalid.values()) == 0,
        "timestamp_ranges": all(
            r["min"] == start and r["max"] == end
            for r in ranges.values()
        )
    }

    report = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "rows": row_count,
        "features": len(features),
        "symbols": symbols,
        "duplicate_keys": duplicate_keys,
        "null_keys": null_keys,
        "nulls_by_feature": nulls,
        "invalid_values_by_feature": invalid,
        "timestamp_ranges": ranges,
        "checks": checks,
        "status": "PASS" if all(checks.values()) else "FAIL"
    }

    output = Path(
        "/home/jovyan/work/docs/feature_engineering/"
        "exhaustive_feature_audit.json"
    )

    output.write_text(json.dumps(report, indent=2))

    for name, status in checks.items():
        print(f"{name}: {'PASS' if status else 'FAIL'}")

    print("\nNULL COUNTS:")
    for name, count in nulls.items():
        if count:
            print(f"{name}: {count}")

    print("\nINVALID VALUES:", sum(invalid.values()))
    print("DUPLICATE KEYS:", duplicate_keys)
    print("TOTAL ROWS:", row_count)
    print("REPORT:", output)

    assert all(checks.values()), "FEATURE_AUDIT_FAILED"

    print("EXHAUSTIVE_FEATURE_AUDIT_PASSED")

finally:
    spark.stop()
