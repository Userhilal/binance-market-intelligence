
#!/usr/bin/env python3
"""Phase 4 - Step 4.6: Low-volatility floor impact audit."""

import csv
import json
import math
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ROOT = Path("/home/jovyan/work")
CONFIG_PATH = ROOT / "config" / "anomaly_detection.json"

REPORT_DIR = ROOT / "docs" / "feature_engineering"
CSV_PATH = REPORT_DIR / "low_volatility_floor_impact.csv"
JSON_PATH = REPORT_DIR / "low_volatility_floor_impact.json"

FLOORS = [1e-6, 1e-5, 5e-5, 1e-4]

EVENT_TIMESTAMP_US = 1786872840000000


def main():

    with CONFIG_PATH.open(encoding="utf-8") as f:
        config = json.load(f)

    spark = (
        SparkSession.builder
        .appName("LowVolatilityFloorImpactAudit")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:

        df = (
            spark.read.format("delta")
            .load(config["prepared_delta_path"])
        )

        required = {
            "symbol", "split", "open_time_us",
            "volatility_60m", "return_zscore_60m",
            "volume_zscore_15m", "volume_zscore_60m",
            "trades_zscore_15m", "trades_zscore_60m"
        }

        missing = required - set(df.columns)

        if missing:
            raise RuntimeError(
                f"Missing columns: {sorted(missing)}"
            )

        threshold = float(config["rule_zscore_threshold"])
        extreme = float(
            config["extreme_price_zscore_threshold"]
        )

        std = F.col("volatility_60m").cast("double")
        z = F.col("return_zscore_60m").cast("double")
        abs_z = F.abs(z)

        price = F.when(
            abs_z >= threshold, 1
        ).otherwise(0)

        volume = F.when(
            F.greatest(
                F.col("volume_zscore_15m"),
                F.col("volume_zscore_60m")
            ) >= threshold,
            1
        ).otherwise(0)

        activity = F.when(
            F.greatest(
                F.col("trades_zscore_15m"),
                F.col("trades_zscore_60m")
            ) >= threshold,
            1
        ).otherwise(0)

        raw_rule = (
            ((price + volume + activity) >= 2)
            | (abs_z >= extreme)
        )

        aggregations = [
            F.count("*").alias("total_rows")
        ]

        for floor in FLOORS:

            tag = f"{floor:.0e}"

            reliable = (
                std.isNotNull()
                & ~F.isnan(std)
                & ~std.isin(float("inf"), float("-inf"))
                & (std >= floor)
            )

            guarded_price = F.when(
                reliable & (abs_z >= threshold),
                1
            ).otherwise(0)

            guarded_extreme = (
                reliable & (abs_z >= extreme)
            )

            guarded_rule = (
                ((guarded_price + volume + activity) >= 2)
                | guarded_extreme
            )

            aggregations.extend([

                F.sum(
                    F.when(~reliable, 1).otherwise(0)
                ).alias(f"unreliable_rows_{tag}"),

                F.sum(price).alias(
                    f"price_alerts_before_{tag}"
                ),

                F.sum(guarded_price).alias(
                    f"price_alerts_after_{tag}"
                ),

                F.sum(
                    F.when(raw_rule, 1).otherwise(0)
                ).alias(f"composite_before_{tag}"),

                F.sum(
                    F.when(guarded_rule, 1).otherwise(0)
                ).alias(f"composite_after_{tag}"),

                F.sum(
                    F.when(
                        raw_rule & ~guarded_rule, 1
                    ).otherwise(0)
                ).alias(f"composite_suppressed_{tag}")

            ])

        result = (
            df.groupBy("symbol", "split")
            .agg(*aggregations)
            .orderBy("symbol", "split")
            .collect()
        )

        rows = []

        for record in result:

            row = record.asDict()
            total = row["total_rows"]

            for floor in FLOORS:

                tag = f"{floor:.0e}"

                affected = row[f"unreliable_rows_{tag}"]

                row[f"unreliable_pct_{tag}"] = (
                    affected / total * 100
                )

            rows.append(row)

        REPORT_DIR.mkdir(parents=True, exist_ok=True)

        with CSV_PATH.open(
            "w", newline="", encoding="utf-8"
        ) as f:

            writer = csv.DictWriter(
                f, fieldnames=list(rows[0].keys())
            )
            writer.writeheader()
            writer.writerows(rows)

        event_rows = (
            df.filter(
                F.col("open_time_us") == EVENT_TIMESTAMP_US
            )
            .select(
                "symbol", "split", "open_time_us",
                "volatility_60m", "return_zscore_60m"
            )
            .collect()
        )

        event_results = []

        for event in event_rows:

            event_data = event.asDict()

            std_value = event_data["volatility_60m"]
            z_value = event_data["return_zscore_60m"]

            for floor in FLOORS:

                reliable = (
                    std_value is not None
                    and math.isfinite(float(std_value))
                    and float(std_value) >= floor
                )

                event_results.append({
                    "symbol": event_data["symbol"],
                    "split": event_data["split"],
                    "floor": floor,
                    "volatility_60m": std_value,
                    "original_zscore": z_value,
                    "price_zscore_usable": reliable,
                    "guarded_zscore": (
                        z_value if reliable else None
                    )
                })

        report = {
            "phase": "Phase 4 - Low-volatility floor impact",
            "source": config["prepared_delta_path"],
            "candidate_floors": FLOORS,
            "rule_threshold": threshold,
            "extreme_price_threshold": extreme,
            "policy": (
                "Suppress return Z-score when rolling standard "
                "deviation is below the candidate floor. "
                "Do not replace the denominator."
            ),
            "results": rows,
            "august_16_event": event_results
        }

        with JSON_PATH.open("w", encoding="utf-8") as f:
            json.dump(report, f, indent=2)

        print("\n===== FLOOR IMPACT RESULTS =====")

        for row in rows:
            print("\n", row)

        print("\n===== AUGUST 16 EVENT =====")

        for event in event_results:
            print(event)

        print("\nAUDIT COMPLETED")
        print(CSV_PATH)
        print(JSON_PATH)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
