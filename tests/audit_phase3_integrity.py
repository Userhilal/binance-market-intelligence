import json
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("Phase3FeatureIntegrityAudit")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    df = spark.read.format("delta").load(
        "/home/jovyan/lakehouse/silver/market_features"
    ).cache()

    total = df.count()

    required = ["symbol", "open_time_us"]
    missing = [c for c in required if c not in df.columns]

    if missing:
        raise ValueError(f"Missing columns: {missing}")

    expected_symbols = {"BTCUSDT", "ETHUSDT"}

    symbol_stats = (
        df.groupBy("symbol")
        .agg(
            F.count("*").alias("rows"),
            F.min("open_time_us").alias("min_time"),
            F.max("open_time_us").alias("max_time")
        )
        .collect()
    )

    symbol_rows = {
        r["symbol"]: int(r["rows"])
        for r in symbol_stats
    }

    duplicate_keys = (
        df.groupBy("symbol", "open_time_us")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    window = (
        Window.partitionBy("symbol")
        .orderBy("open_time_us")
    )

    continuity = (
        df.withColumn(
            "_previous",
            F.lag("open_time_us").over(window)
        )
        .withColumn(
            "_delta",
            F.col("open_time_us") - F.col("_previous")
        )
    )

    bad_intervals = continuity.filter(
        F.col("_previous").isNotNull()
        & (F.col("_delta") != 60000000)
    ).count()

    numeric_types = {
        "byte", "short", "integer", "long",
        "float", "double", "decimal"
    }

    numeric_cols = [
        field.name
        for field in df.schema.fields
        if field.dataType.typeName() in numeric_types
        and field.name != "open_time_us"
    ]

    expressions = []

    for i, name in enumerate(numeric_cols):
        x = F.col(name).cast("double")

        expressions.extend([
            F.sum(
                F.when(F.col(name).isNull(), 1).otherwise(0)
            ).alias(f"null_{i}"),

            F.sum(
                F.when(
                    x.isNotNull() & F.isnan(x), 1
                ).otherwise(0)
            ).alias(f"nan_{i}"),

            F.sum(
                F.when(
                    x.isNotNull()
                    & (F.abs(x) == float("inf")), 1
                ).otherwise(0)
            ).alias(f"inf_{i}")
        ])

    aggregate = df.agg(*expressions).first().asDict()

    feature_metrics = {}

    for i, name in enumerate(numeric_cols):
        feature_metrics[name] = {
            "null": int(aggregate.get(f"null_{i}") or 0),
            "nan": int(aggregate.get(f"nan_{i}") or 0),
            "infinity": int(aggregate.get(f"inf_{i}") or 0)
        }

    total_nan = sum(x["nan"] for x in feature_metrics.values())
    total_inf = sum(x["infinity"] for x in feature_metrics.values())

    checks = {
        "expected_symbols": set(symbol_rows) == expected_symbols,
        "rows_per_symbol": all(
            symbol_rows.get(s) == 525600
            for s in expected_symbols
        ),
        "unique_symbol_timestamp": duplicate_keys == 0,
        "one_minute_continuity": bad_intervals == 0,
        "no_nan": total_nan == 0,
        "no_infinity": total_inf == 0
    }

    for name, result in checks.items():
        print(f"{name}: {'PASS' if result else 'FAIL'}")

    report = {
        "phase": 3,
        "audit": "feature_integrity",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "total_rows": total,
        "columns": df.columns,
        "numeric_columns": numeric_cols,
        "numeric_column_count": len(numeric_cols),
        "symbol_statistics": symbol_rows,
        "duplicate_keys": duplicate_keys,
        "bad_one_minute_intervals": bad_intervals,
        "feature_metrics": feature_metrics,
        "checks": checks,
        "status": "PASS" if all(checks.values()) else "REVIEW_REQUIRED"
    }

    output = Path(
        "/home/jovyan/work/docs/feature_engineering/"
        "phase3_integrity_audit.json"
    )

    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2))

    print("\nNumeric columns:", len(numeric_cols))
    print("Total rows:", total)
    print("Report:", output)
    print("PHASE3_INTEGRITY_AUDIT_COMPLETED")

finally:
    df.unpersist()
    spark.stop()
