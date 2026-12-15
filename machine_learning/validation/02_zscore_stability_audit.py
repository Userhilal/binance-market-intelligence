"""
BINANCE Z-SCORE STABILITY AUDIT

Purpose:
- Investigate zero and near-zero rolling standard deviations.
- Explain missing return Z-scores.
- Identify extreme Z-scores.
- Compare recomputed Z-scores with stored Delta features.
- Export the TOP 50 extreme observations for each symbol and window.

Windows: 5m, 15m, 60m
Symbols: BTCUSDT, ETHUSDT

Outputs:
- docs/feature_engineering/zscore_stability_audit.csv
- docs/feature_engineering/zscore_extreme_cases.csv

The source Delta table is read-only. This script does not modify it.
"""

import csv
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


# ============================================================
# CONFIGURATION
# ============================================================

ROOT = Path("/home/jovyan/work")

DELTA_PATH = (
    "/home/jovyan/lakehouse/silver/market_features"
)

REPORT_DIR = (
    ROOT / "docs" / "feature_engineering"
)

REPORT_FILE = (
    REPORT_DIR / "zscore_stability_audit.csv"
)

EXTREME_CASES_FILE = (
    REPORT_DIR / "zscore_extreme_cases.csv"
)

WINDOWS = [5, 15, 60]

# Number of extreme observations retained per symbol and window.
TOP_N = 50

# Tolerance used to compare stored and recomputed Z-scores.
COMPARISON_TOLERANCE = 1e-9

# Diagnostic thresholds only. They do not modify or clip values.
STD_THRESHOLDS = [
    1e-8,
    1e-7,
    1e-6,
]

ZSCORE_THRESHOLDS = [10, 20, 100]

# Spark's session timezone is UTC. Therefore date_format() below
# exports the timestamp as an explicit UTC ISO-8601 string.
UTC_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"


# ============================================================
# CSV OUTPUT SCHEMAS
# ============================================================

SUMMARY_FIELDS = [
    "symbol",
    "total_rows",
    "insufficient_history_rows",
    "zero_std_windows",
    "minimum_positive_std",
    "maximum_absolute_zscore",
    "recomputed_nulls",
    "null_mismatches",
    "value_mismatches",
]

SUMMARY_FIELDS.extend(
    f"positive_std_below_{threshold:.0e}"
    for threshold in STD_THRESHOLDS
)

SUMMARY_FIELDS.extend(
    f"absolute_zscore_above_{threshold}"
    for threshold in ZSCORE_THRESHOLDS
)

SUMMARY_FIELDS.append("window_minutes")


EXTREME_CASE_FIELDS = [
    "symbol",
    "window_minutes",
    "rank_within_symbol",
    "open_time_utc",
    "log_return_1m",
    "past_mean",
    "past_std",
    "recomputed_zscore",
    "absolute_zscore",
    "stored_zscore",
    "absolute_difference",
    "comparison_status",
]


# ============================================================
# HELPER FUNCTIONS
# ============================================================

def write_csv(file_path, fieldnames, rows):
    """Write rows to a UTF-8 CSV file, including its header."""
    file_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with open(
        file_path,
        "w",
        newline="",
        encoding="utf-8-sig",
    ) as output_file:
        writer = csv.DictWriter(
            output_file,
            fieldnames=fieldnames,
            extrasaction="ignore",
        )

        writer.writeheader()
        writer.writerows(rows)


def build_spark_session():
    """Create the Spark session with Delta Lake support."""
    return (
        SparkSession.builder
        .appName("BinanceZScoreStabilityAudit")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config(
            "spark.sql.shuffle.partitions",
            "4",
        )
        .config(
            "spark.sql.session.timeZone",
            "UTC",
        )
        .getOrCreate()
    )


# ============================================================
# MAIN
# ============================================================

def main():
    spark = None

    try:
        # ----------------------------------------------------
        # START SPARK
        # ----------------------------------------------------

        spark = build_spark_session()
        spark.sparkContext.setLogLevel("ERROR")

        print("=" * 70)
        print("BINANCE Z-SCORE STABILITY AUDIT")
        print("=" * 70)

        print("\nCONFIGURATION")
        print("Delta dataset:", DELTA_PATH)
        print("Rolling windows:", WINDOWS)
        print("Top extreme cases per symbol/window:", TOP_N)
        print("Comparison tolerance:", COMPARISON_TOLERANCE)
        print("Timestamp timezone: UTC")

        # ----------------------------------------------------
        # STEP 1: LOAD DELTA FEATURES
        # ----------------------------------------------------

        print("\nLOADING DELTA FEATURE DATASET...")

        df = (
            spark.read
            .format("delta")
            .load(DELTA_PATH)
        )

        required_columns = {
            "symbol",
            "open_time",
            "log_return_1m",
        }

        missing_columns = (
            required_columns - set(df.columns)
        )

        if missing_columns:
            raise ValueError(
                f"Missing required columns: {sorted(missing_columns)}"
            )

        total_rows = df.count()

        symbols = sorted(
            row["symbol"]
            for row in (
                df.select("symbol")
                .distinct()
                .collect()
            )
        )

        print("Total rows:", f"{total_rows:,}")
        print("Symbols:", symbols)

        summaries = []
        extreme_records = []

        # ----------------------------------------------------
        # STEP 2: INVESTIGATE EACH ROLLING WINDOW
        # ----------------------------------------------------

        for minutes in WINDOWS:

            print("\n" + "=" * 70)
            print(f"ANALYZING {minutes}-MINUTE WINDOW")
            print("=" * 70)

            stored_column = (
                f"return_zscore_{minutes}m"
            )

            if stored_column not in df.columns:
                raise ValueError(
                    f"Missing stored feature: {stored_column}"
                )

            # The current observation is excluded.
            # Only the previous `minutes` observations form
            # the historical baseline.
            rolling_window = (
                Window
                .partitionBy("symbol")
                .orderBy("open_time")
                .rowsBetween(-minutes, -1)
            )

            # ------------------------------------------------
            # STEP 3: RECOMPUTE HISTORICAL STATISTICS
            # ------------------------------------------------

            audit = (
                df.select(
                    "symbol",
                    "open_time",
                    "log_return_1m",
                    F.col(stored_column).alias(
                        "_stored_zscore"
                    ),
                )

                .withColumn(
                    "_past_count",
                    F.count("log_return_1m").over(
                        rolling_window
                    ),
                )

                .withColumn(
                    "_past_mean",
                    F.avg("log_return_1m").over(
                        rolling_window
                    ),
                )

                .withColumn(
                    "_past_std",
                    F.stddev_samp(
                        "log_return_1m"
                    ).over(rolling_window),
                )

                .withColumn(
                    "_recomputed_zscore",
                    F.when(
                        (
                            (F.col("_past_count") == minutes)
                            & (F.col("_past_std") > 0)
                            & F.col("log_return_1m").isNotNull()
                        ),
                        (
                            F.col("log_return_1m")
                            - F.col("_past_mean")
                        ) / F.col("_past_std"),
                    ),
                )
            )

            # Row-level comparison between the stored and
            # independently recomputed Z-score.
            stored_is_null = F.col("_stored_zscore").isNull()
            recomputed_is_null = (
                F.col("_recomputed_zscore").isNull()
            )

            absolute_difference = F.abs(
                F.col("_stored_zscore")
                - F.col("_recomputed_zscore")
            )

            audit = (
                audit
                .withColumn(
                    "_absolute_difference",
                    F.when(
                        (~stored_is_null) & (~recomputed_is_null),
                        absolute_difference,
                    ),
                )
                .withColumn(
                    "_comparison_status",
                    F.when(
                        stored_is_null != recomputed_is_null,
                        F.lit("NULL_MISMATCH"),
                    )
                    .when(
                        stored_is_null & recomputed_is_null,
                        F.lit("MATCH"),
                    )
                    .when(
                        absolute_difference > COMPARISON_TOLERANCE,
                        F.lit("VALUE_MISMATCH"),
                    )
                    .otherwise(F.lit("MATCH")),
                )
            )

            # ------------------------------------------------
            # STEP 4: AGGREGATE STABILITY STATISTICS
            # ------------------------------------------------

            aggregations = [
                F.count("*").alias("total_rows"),

                F.sum(
                    F.when(
                        F.col("_past_count") < minutes,
                        1,
                    ).otherwise(0)
                ).alias("insufficient_history_rows"),

                F.sum(
                    F.when(
                        (
                            (F.col("_past_count") == minutes)
                            & (F.col("_past_std") == 0)
                        ),
                        1,
                    ).otherwise(0)
                ).alias("zero_std_windows"),

                F.min(
                    F.when(
                        F.col("_past_std") > 0,
                        F.col("_past_std"),
                    )
                ).alias("minimum_positive_std"),

                F.max(
                    F.abs(F.col("_recomputed_zscore"))
                ).alias("maximum_absolute_zscore"),

                F.sum(
                    F.when(
                        F.col("_recomputed_zscore").isNull(),
                        1,
                    ).otherwise(0)
                ).alias("recomputed_nulls"),

                F.sum(
                    F.when(
                        F.col("_comparison_status") == "NULL_MISMATCH",
                        1,
                    ).otherwise(0)
                ).alias("null_mismatches"),

                F.sum(
                    F.when(
                        F.col("_comparison_status") == "VALUE_MISMATCH",
                        1,
                    ).otherwise(0)
                ).alias("value_mismatches"),
            ]

            # Near-zero standard deviation diagnostics.
            # These thresholds are diagnostic only.
            for threshold in STD_THRESHOLDS:

                name = (
                    f"positive_std_below_{threshold:.0e}"
                )

                aggregations.append(
                    F.sum(
                        F.when(
                            (
                                (F.col("_past_count") == minutes)
                                & (F.col("_past_std") > 0)
                                & (F.col("_past_std") < threshold)
                            ),
                            1,
                        ).otherwise(0)
                    ).alias(name)
                )

            # Extreme Z-score counts.
            for threshold in ZSCORE_THRESHOLDS:

                aggregations.append(
                    F.sum(
                        F.when(
                            F.abs(
                                F.col("_recomputed_zscore")
                            ) > threshold,
                            1,
                        ).otherwise(0)
                    ).alias(
                        f"absolute_zscore_above_{threshold}"
                    )
                )

            summary = (
                audit
                .groupBy("symbol")
                .agg(*aggregations)
                .orderBy("symbol")
            )

            result_rows = summary.collect()

            for row in result_rows:

                result = row.asDict()
                result["window_minutes"] = minutes

                summaries.append(result)

                print("\nSYMBOL:", result["symbol"])

                for key, value in result.items():

                    if key != "symbol":
                        print(f"{key}: {value}")

            # ------------------------------------------------
            # STEP 5: IDENTIFY TOP 50 EXTREME OBSERVATIONS
            #         FOR EACH SYMBOL
            # ------------------------------------------------

            print(
                f"\nTOP {TOP_N} EXTREME Z-SCORES "
                f"PER SYMBOL - {minutes} MINUTES"
            )

            extreme_window = (
                Window
                .partitionBy("symbol")
                .orderBy(
                    F.abs(
                        F.col("_recomputed_zscore")
                    ).desc(),
                    F.col("open_time").asc(),
                )
            )

            ranked_extremes = (
                audit
                .filter(
                    F.col("_recomputed_zscore").isNotNull()
                )
                .withColumn(
                    "_rank",
                    F.row_number().over(extreme_window),
                )
                .filter(
                    F.col("_rank") <= TOP_N
                )
                # The Spark session timezone is UTC.
                # The trailing Z explicitly identifies UTC.
                .withColumn(
                    "_open_time_utc",
                    F.date_format(
                        F.col("open_time").cast("timestamp"),
                        UTC_TIMESTAMP_FORMAT,
                    ),
                )
                .select(
                    F.col("symbol"),
                    F.lit(minutes).alias("window_minutes"),
                    F.col("_rank").alias("rank_within_symbol"),
                    F.col("_open_time_utc").alias("open_time_utc"),
                    F.col("log_return_1m"),
                    F.col("_past_mean").alias("past_mean"),
                    F.col("_past_std").alias("past_std"),
                    F.col("_recomputed_zscore").alias(
                        "recomputed_zscore"
                    ),
                    F.abs(
                        F.col("_recomputed_zscore")
                    ).alias("absolute_zscore"),
                    F.col("_stored_zscore").alias("stored_zscore"),
                    F.col("_absolute_difference").alias(
                        "absolute_difference"
                    ),
                    F.col("_comparison_status").alias(
                        "comparison_status"
                    ),
                )
                .orderBy(
                    "symbol",
                    "rank_within_symbol",
                )
            )

            # Collect at most TOP_N rows per symbol for this window.
            current_extremes = [
                row.asDict(recursive=True)
                for row in ranked_extremes.collect()
            ]

            extreme_records.extend(current_extremes)

            print(
                "Extreme observations exported for this window:",
                len(current_extremes),
            )

            # Display the first 10 per symbol for a readable
            # console preview. The CSV still contains TOP_N.
            print("\nTOP 10 PREVIEW PER SYMBOL")

            (
                ranked_extremes
                .filter(
                    F.col("rank_within_symbol") <= 10
                )
                .show(20, truncate=False)
            )

        # ----------------------------------------------------
        # STEP 6: SAVE BOTH CSV REPORTS
        # ----------------------------------------------------

        REPORT_DIR.mkdir(
            parents=True,
            exist_ok=True,
        )

        write_csv(
            REPORT_FILE,
            SUMMARY_FIELDS,
            summaries,
        )

        write_csv(
            EXTREME_CASES_FILE,
            EXTREME_CASE_FIELDS,
            extreme_records,
        )

        # ----------------------------------------------------
        # STEP 7: FINAL RESULTS
        # ----------------------------------------------------

        print("\n" + "=" * 70)
        print("Z-SCORE STABILITY AUDIT COMPLETED")
        print("=" * 70)

        print("Windows analyzed:", WINDOWS)
        print("Symbols analyzed:", symbols)
        print("Top N per symbol/window:", TOP_N)
        print("Total extreme cases exported:", len(extreme_records))

        print("\nREPORTS")
        print("Stability report:", REPORT_FILE)
        print("Extreme cases report:", EXTREME_CASES_FILE)

        print("\nSOURCE DATA")
        print("The Delta feature dataset was read only.")
        print("No Delta table or ML model was modified.")

        print("=" * 70)

    finally:
        if spark is not None:
            spark.stop()
            print("\nSpark session stopped.")


if __name__ == "__main__":
    main()
