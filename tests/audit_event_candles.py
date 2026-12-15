import json
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window, functions as F

spark = (
    SparkSession.builder
    .appName("Phase3EventCandleAudit")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    path = "/home/jovyan/lakehouse/silver/market_features"
    df = spark.read.format("delta").load(path)

    required = [
        "symbol", "open_time", "open", "high",
        "low", "close", "base_volume", "quote_volume",
        "trade_count", "log_return_1m"
    ]

    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"Missing columns: {missing}")

    base = df.withColumn(
        "_epoch", F.unix_timestamp("open_time")
    )

    targets = [
        ("BTCUSDT", "2026-01-24 13:59:00", 5),
        ("BTCUSDT", "2026-08-16 09:34:00", 60),
        ("ETHUSDT", "2026-03-23 11:05:00", 15),
        ("ETHUSDT", "2026-09-04 12:30:00", 15)
    ]

    results = []

    for symbol, event, minutes in targets:

        print(f"\n{'=' * 65}")
        print(f"{symbol} | {event} | WINDOW {minutes}m")
        print("=" * 65)

        w = (
            Window.partitionBy("symbol")
            .orderBy("open_time")
            .rowsBetween(-minutes, -1)
        )

        analyzed = (
            base
            .withColumn(
                "baseline_count",
                F.count("log_return_1m").over(w)
            )
            .withColumn(
                "baseline_mean",
                F.avg("log_return_1m").over(w)
            )
            .withColumn(
                "baseline_std",
                F.stddev_samp("log_return_1m").over(w)
            )
            .withColumn(
                "baseline_min",
                F.min("log_return_1m").over(w)
            )
            .withColumn(
                "baseline_max",
                F.max("log_return_1m").over(w)
            )
        )

        event_epoch = int(
            datetime.strptime(
                event, "%Y-%m-%d %H:%M:%S"
            ).replace(tzinfo=timezone.utc).timestamp()
        )

        subset = (
            analyzed
            .filter(
                (F.col("symbol") == symbol)
                & (F.col("_epoch") >= event_epoch - minutes * 60)
                & (F.col("_epoch") <= event_epoch)
            )
            .withColumn(
                "row_role",
                F.when(
                    F.col("_epoch") == event_epoch,
                    "EVENT"
                ).otherwise("BASELINE")
            )
        )

        rows = [
            r.asDict(recursive=True)
            for r in (
                subset.select(
                    "symbol",
                    F.col("open_time").cast("string").alias("open_time"),
                    "row_role",
                    "open", "high", "low", "close",
                    "base_volume", "quote_volume",
                    "trade_count", "log_return_1m",
                    "baseline_count", "baseline_mean",
                    "baseline_std", "baseline_min",
                    "baseline_max",
                    F.col(
                        f"return_zscore_{minutes}m"
                    ).alias("stored_zscore")
                )
                .orderBy("open_time")
                .collect()
            )
        ]

        baseline = [
            r for r in rows if r["row_role"] == "BASELINE"
        ]

        event_rows = [
            r for r in rows if r["row_role"] == "EVENT"
        ]

        if len(rows) != minutes + 1 or len(event_rows) != 1:
            raise ValueError(
                f"Unexpected candle count: {len(rows)}"
            )

        unique_closes = len({
            str(r["close"]) for r in baseline
        })

        event_row = event_rows[0]

        print("Baseline candles:", len(baseline))
        print("Unique baseline closes:", unique_closes)
        print("Baseline STD:", event_row["baseline_std"])
        print("Stored Z-score:", event_row["stored_zscore"])

        print("\nCANDLE DETAILS:")

        for r in rows:
            print(
                r["row_role"],
                r["open_time"],
                "| Close:", r["close"],
                "| Base volume:", r["base_volume"],
                "| Quote volume:", r["quote_volume"],
                "| Trades:", r["trade_count"],
                "| Return:", r["log_return_1m"]
            )

        results.append({
            "symbol": symbol,
            "event": event,
            "window_minutes": minutes,
            "baseline_unique_closes": unique_closes,
            "candles": rows
        })

    report = {
        "phase": 3,
        "audit": "real_market_activity",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "events": results
    }

    output = Path(
        "/home/jovyan/work/docs/feature_engineering/"
        "zscore_event_candles.json"
    )

    output.parent.mkdir(parents=True, exist_ok=True)

    output.write_text(
        json.dumps(report, indent=2, default=str)
    )

    print("\nEVENT_CANDLE_AUDIT_COMPLETED")
    print("REPORT:", output)

finally:
    spark.stop()
