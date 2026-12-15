import json
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

FEATURES = [
    "simple_return_1m", "log_return_1m", "abs_log_return",
    "volume_change_1m", "trades_change_1m",
    "taker_buy_ratio", "hour_utc", "hour_sin", "hour_cos",
    "volatility_5m", "return_zscore_5m",
    "volume_zscore_5m", "trades_zscore_5m",
    "volatility_15m", "return_zscore_15m",
    "volume_zscore_15m", "trades_zscore_15m",
    "volatility_60m", "return_zscore_60m",
    "volume_zscore_60m", "trades_zscore_60m"
]

spark = (
    SparkSession.builder
    .appName("Phase3NullDiagnostic")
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
    )

    missing = [c for c in FEATURES if c not in df.columns]
    if missing:
        raise ValueError(f"Missing features: {missing}")

    expressions = []

    for i, name in enumerate(FEATURES):
        c = F.col(name)
        t = F.col("open_time_us")

        expressions.extend([
            F.count(F.when(c.isNull(), 1)).alias(f"n_{i}"),
            F.min(F.when(c.isNull(), t)).alias(f"first_null_{i}"),
            F.max(F.when(c.isNull(), t)).alias(f"last_null_{i}"),
            F.min(F.when(c.isNotNull(), t)).alias(f"first_valid_{i}")
        ])

    rows = df.groupBy("symbol").agg(*expressions).collect()

    per_symbol = {}

    for row in rows:
        d = row.asDict()
        symbol = d["symbol"]
        per_symbol[symbol] = {}

        for i, name in enumerate(FEATURES):
            null_count = int(d[f"n_{i}"] or 0)
            first_null = d[f"first_null_{i}"]
            last_null = d[f"last_null_{i}"]
            first_valid = d[f"first_valid_{i}"]

            leading_only = (
                null_count == 0
                or (
                    last_null is not None
                    and first_valid is not None
                    and last_null < first_valid
                )
            )

            per_symbol[symbol][name] = {
                "null_count": null_count,
                "first_null_us": first_null,
                "last_null_us": last_null,
                "first_valid_us": first_valid,
                "nulls_only_at_start": leading_only
            }

    totals = {}

    for name in FEATURES:
        totals[name] = sum(
            per_symbol[s][name]["null_count"]
            for s in per_symbol
        )

    report = {
        "phase": 3,
        "audit": "null_diagnostic",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "feature_count": len(FEATURES),
        "symbols": list(per_symbol.keys()),
        "total_rows": df.count(),
        "null_totals": totals,
        "per_symbol": per_symbol,
        "status": "DIAGNOSTIC_ONLY"
    }

    output = Path(
        "/home/jovyan/work/docs/feature_engineering/"
        "phase3_null_diagnostic.json"
    )

    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2))

    for name in FEATURES:
        print(f"\n{name}:")
        for symbol in sorted(per_symbol):
            m = per_symbol[symbol][name]
            print(
                f"  {symbol}: NULL={m['null_count']}, "
                f"leading_only={m['nulls_only_at_start']}"
            )

    print("\nTotal features:", len(FEATURES))
    print("Report:", output)
    print("PHASE3_NULL_DIAGNOSTIC_COMPLETED")

finally:
    spark.stop()
