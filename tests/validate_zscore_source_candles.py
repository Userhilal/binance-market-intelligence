import json
import statistics
from pathlib import Path
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window, functions as F

spark = (
    SparkSession.builder
    .appName("Phase3SourceCandleValidation")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

try:
    source = "/home/jovyan/lakehouse/silver/market_features"
    df = spark.read.format("delta").load(source)

    targets = [
        ("BTCUSDT", "2026-01-24 13:59:00", 5),
        ("BTCUSDT", "2026-08-16 09:34:00", 60),
        ("ETHUSDT", "2026-03-23 11:05:00", 15),
        ("ETHUSDT", "2026-09-04 12:30:00", 15),
    ]

    w = Window.partitionBy("symbol").orderBy("open_time")

    df = (
        df
        .withColumn("_ts", F.to_timestamp("open_time"))
        .withColumn("_close", F.col("close").cast("double"))
        .withColumn("_previous_close", F.lag("_close").over(w))
        .withColumn("_previous_ts", F.lag("_ts").over(w))
        .withColumn(
            "_recomputed_return",
            F.when(
                F.col("_previous_close") > 0,
                F.log(F.col("_close") / F.col("_previous_close"))
            )
        )
        .withColumn(
            "_gap_minutes",
            (
                F.unix_timestamp("_ts")
                - F.unix_timestamp("_previous_ts")
            ) / 60.0
        )
    )

    summaries = []
    all_candles = []

    for symbol, target_text, minutes in targets:

        target = datetime.strptime(
            target_text, "%Y-%m-%d %H:%M:%S"
        )
        start = target - timedelta(minutes=minutes)

        rows = (
            df
            .filter(
                (F.col("symbol") == symbol)
                & (F.col("_ts") >= F.lit(start))
                & (F.col("_ts") <= F.lit(target))
            )
            .select(
                F.date_format(
                    "_ts", "yyyy-MM-dd HH:mm:ss"
                ).alias("timestamp"),
                F.col("open").cast("double").alias("open"),
                F.col("high").cast("double").alias("high"),
                F.col("low").cast("double").alias("low"),
                F.col("close").cast("double").alias("close"),
                F.col("base_volume").cast("double").alias("volume"),
                F.col("trade_count").cast("long").alias("trades"),
                F.col("log_return_1m").cast("double").alias("stored_return"),
                F.col("_recomputed_return").alias("recomputed_return"),
                F.col("_gap_minutes").alias("gap_minutes")
            )
            .orderBy("timestamp")
            .collect()
        )

        records = [r.asDict(recursive=True) for r in rows]

        event = next(
            (r for r in records if r["timestamp"] == target_text),
            None
        )

        baseline = [
            r for r in records
            if r["timestamp"] < target_text
        ]

        valid_returns = [
            r["stored_return"] for r in baseline
            if r["stored_return"] is not None
        ]

        gaps = [
            r["gap_minutes"] for r in records[1:]
        ]

        gap_errors = sum(
            g is None or abs(float(g) - 1.0) > 1e-9
            for g in gaps
        )

        return_errors = sum(
            abs(r["stored_return"] - r["recomputed_return"]) > 1e-10
            for r in records
            if r["stored_return"] is not None
            and r["recomputed_return"] is not None
        )

        ohlc_errors = sum(
            r["high"] < max(r["open"], r["close"])
            or r["low"] > min(r["open"], r["close"])
            or r["high"] < r["low"]
            for r in records
        )

        baseline_closes = [
            r["close"] for r in baseline
            if r["close"] is not None
        ]

        summary = {
            "symbol": symbol,
            "event": target_text,
            "window_minutes": minutes,
            "expected_rows": minutes + 1,
            "actual_rows": len(records),
            "timestamp_gap_errors": gap_errors,
            "return_mismatches": return_errors,
            "ohlc_errors": ohlc_errors,
            "baseline_unique_closes": len(set(baseline_closes)),
            "baseline_close_min": min(baseline_closes) if baseline_closes else None,
            "baseline_close_max": max(baseline_closes) if baseline_closes else None,
            "baseline_return_min": min(valid_returns) if valid_returns else None,
            "baseline_return_max": max(valid_returns) if valid_returns else None,
            "baseline_return_std": statistics.stdev(valid_returns) if len(valid_returns) > 1 else None,
            "event_found": event is not None,
            "event_stored_return": event["stored_return"] if event else None,
            "event_recomputed_return": event["recomputed_return"] if event else None,
        }

        summaries.append(summary)

        for r in records:
            r["symbol"] = symbol
            r["event"] = target_text
            r["window_minutes"] = minutes
            all_candles.append(r)

        print("\n==========", symbol, minutes, "MINUTES ==========")
        print(json.dumps(summary, indent=2, default=str))

    output = Path(
        "/home/jovyan/work/docs/feature_engineering"
    )
    output.mkdir(parents=True, exist_ok=True)

    report = {
        "phase": 3,
        "audit": "source_candle_validation",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "source": source,
        "summaries": summaries,
        "candles": all_candles
    }

    report_path = output / "zscore_source_candle_validation.json"
    report_path.write_text(
        json.dumps(report, indent=2, default=str)
    )

    print("\nEVENTS VALIDATED:", len(summaries))
    print("CANDLES INSPECTED:", len(all_candles))
    print("REPORT:", report_path)
    print("SOURCE_CANDLE_VALIDATION_COMPLETED")

finally:
    spark.stop()
