
import csv
import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


DELTA_PATH = "/home/jovyan/lakehouse/gold/market_features"

OUTPUT_DIR = Path(__file__).resolve().parents[2] / "docs/feature_engineering"

EXPECTED_ROWS = 1_051_200

EXPECTED_SYMBOLS = ["BTCUSDT", "ETHUSDT"]

FEATURE_COLUMNS = [
    "simple_return_1m",
    "log_return_1m",
    "abs_log_return",
    "volume_change_1m",
    "trades_change_1m",
    "taker_buy_ratio",
    "hour_utc",
    "hour_sin",
    "hour_cos",
    "volatility_5m",
    "return_zscore_5m",
    "volume_zscore_5m",
    "trades_zscore_5m",
    "volatility_15m",
    "return_zscore_15m",
    "volume_zscore_15m",
    "trades_zscore_15m",
    "volatility_60m",
    "return_zscore_60m",
    "volume_zscore_60m",
    "trades_zscore_60m"
]


def main():

    spark = (
        SparkSession.builder
        .appName("BinanceFeatureReadinessAudit")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        print("=" * 65)
        print("BINANCE FEATURE READINESS AUDIT")
        print("=" * 65)

        df = (
            spark.read
            .format("delta")
            .load(DELTA_PATH)
        )

        missing_columns = [
            c for c in ["symbol", "open_time"] + FEATURE_COLUMNS
            if c not in df.columns
        ]

        if missing_columns:
            raise ValueError(
                f"Missing required columns: {missing_columns}"
            )

        print("\nDATASET INFORMATION")

        total_rows = df.count()

        symbols = sorted(
            row["symbol"]
            for row in df.select("symbol").distinct().collect()
        )

        print("Total rows:", total_rows)
        print("Symbols:", symbols)
        print("Features:", len(FEATURE_COLUMNS))

        # ------------------------------------------
        # 1. KEY INTEGRITY
        # ------------------------------------------

        print("\nCHECKING DUPLICATE KEYS...")

        duplicate_groups = (
            df.groupBy("symbol", "open_time")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        # ------------------------------------------
        # 2. FEATURE STATISTICS
        # ------------------------------------------

        print("\nCALCULATING FEATURE STATISTICS...")

        expressions = []

        for name in FEATURE_COLUMNS:

            c = F.col(name).cast("double")

            finite = (
                c.isNotNull()
                & (~F.isnan(c))
                & (~c.isin(float("inf"), float("-inf")))
            )

            expressions.extend([

                F.sum(
                    F.when(c.isNull(), 1).otherwise(0)
                ).alias(f"{name}__null"),

                F.sum(
                    F.when(F.isnan(c), 1).otherwise(0)
                ).alias(f"{name}__nan"),

                F.sum(
                    F.when(
                        c.isin(float("inf"), float("-inf")), 1
                    ).otherwise(0)
                ).alias(f"{name}__inf"),

                F.sum(
                    F.when(finite, 1).otherwise(0)
                ).alias(f"{name}__finite"),

                F.avg(
                    F.when(finite, c)
                ).alias(f"{name}__mean"),

                F.stddev_samp(
                    F.when(finite, c)
                ).alias(f"{name}__stddev"),

                F.min(
                    F.when(finite, c)
                ).alias(f"{name}__min"),

                F.max(
                    F.when(finite, c)
                ).alias(f"{name}__max")

            ])

        stats = df.agg(*expressions).first().asDict()

        # ------------------------------------------
        # 3. PERCENTILES
        # ------------------------------------------

        print("\nCALCULATING PERCENTILES...")

        probabilities = [0.01, 0.05, 0.50, 0.95, 0.99]

        quantiles = df.approxQuantile(
            FEATURE_COLUMNS,
            probabilities,
            0.001
        )

        profiles = []

        for index, name in enumerate(FEATURE_COLUMNS):

            values = quantiles[index]

            profiles.append({

                "feature": name,

                "null_count": stats[f"{name}__null"],

                "nan_count": stats[f"{name}__nan"],

                "infinite_count": stats[f"{name}__inf"],

                "finite_count": stats[f"{name}__finite"],

                "mean": stats[f"{name}__mean"],

                "stddev": stats[f"{name}__stddev"],

                "min": stats[f"{name}__min"],

                "p01": values[0] if len(values) > 0 else None,

                "p05": values[1] if len(values) > 1 else None,

                "p50": values[2] if len(values) > 2 else None,

                "p95": values[3] if len(values) > 3 else None,

                "p99": values[4] if len(values) > 4 else None,

                "max": stats[f"{name}__max"]

            })

        # ------------------------------------------
        # 4. NULL COUNTS PER SYMBOL
        # ------------------------------------------

        print("\nCHECKING NULLS PER SYMBOL...")

        null_expressions = [

            F.sum(
                F.when(F.col(name).isNull(), 1).otherwise(0)
            ).alias(name)

            for name in FEATURE_COLUMNS
        ]

        null_by_symbol = [

            row.asDict()

            for row in (
                df.groupBy("symbol")
                .agg(*null_expressions)
                .collect()
            )
        ]

        # ------------------------------------------
        # 5. SYMBOL AND TIMESTAMP SUMMARY
        # ------------------------------------------

        symbol_summary = [

            {
                "symbol": row["symbol"],
                "row_count": row["row_count"],
                "first_timestamp": str(row["first_timestamp"]),
                "last_timestamp": str(row["last_timestamp"])
            }

            for row in (
                df.groupBy("symbol")
                .agg(
                    F.count("*").alias("row_count"),
                    F.min("open_time").alias("first_timestamp"),
                    F.max("open_time").alias("last_timestamp")
                )
                .collect()
            )
        ]

        # ------------------------------------------
        # 6. AUDIT CHECKS
        # ------------------------------------------

        total_nan = sum(
            int(p["nan_count"] or 0) for p in profiles
        )

        total_inf = sum(
            int(p["infinite_count"] or 0) for p in profiles
        )

        checks = {

            "expected_total_rows":
                total_rows == EXPECTED_ROWS,

            "expected_symbols":
                symbols == EXPECTED_SYMBOLS,

            "no_duplicate_feature_keys":
                duplicate_groups == 0,

            "no_nan_values":
                total_nan == 0,

            "no_infinite_values":
                total_inf == 0

        }

        print("\nAUDIT CHECKS")

        for name, passed in checks.items():

            print(
                f"{name}: {'PASS' if passed else 'FAIL'}"
            )

        quality_status = (
            "PASS" if all(checks.values()) else "FAIL"
        )

        # ------------------------------------------
        # 7. SAVE REPORTS
        # ------------------------------------------

        OUTPUT_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        csv_path = (
            OUTPUT_DIR / "feature_readiness_profile.csv"
        )

        json_path = (
            OUTPUT_DIR / "feature_readiness_audit.json"
        )

        with open(
            csv_path,
            "w",
            newline="",
            encoding="utf-8"
        ) as file:

            writer = csv.DictWriter(
                file,
                fieldnames=list(profiles[0].keys())
            )

            writer.writeheader()
            writer.writerows(profiles)

        report = {

            "analysis": "Binance Feature Readiness Audit",

            "total_rows": total_rows,

            "expected_rows": EXPECTED_ROWS,

            "symbols": symbols,

            "feature_count": len(FEATURE_COLUMNS),

            "duplicate_key_groups": duplicate_groups,

            "symbol_summary": symbol_summary,

            "null_counts_by_symbol": null_by_symbol,

            "feature_profiles": profiles,

            "checks": checks,

            "quality_status": quality_status

        }

        with open(
            json_path,
            "w",
            encoding="utf-8"
        ) as file:

            json.dump(
                report,
                file,
                indent=4,
                default=str
            )

        print("\n" + "=" * 65)

        print("FEATURE READINESS RESULTS")

        print("=" * 65)

        print("Total rows:", total_rows)

        print("Features:", len(FEATURE_COLUMNS))

        print("Duplicate groups:", duplicate_groups)

        print("NaN values:", total_nan)

        print("Infinite values:", total_inf)

        print("Quality status:", quality_status)

        print("\nREPORTS SAVED:")

        print(json_path)

        print(csv_path)

        print("\nFEATURE_READINESS_AUDIT_COMPLETED")

        if quality_status != "PASS":
            raise RuntimeError("Feature readiness checks failed.")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
