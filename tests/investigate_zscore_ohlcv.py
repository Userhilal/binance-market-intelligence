import json
from pathlib import Path
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("ZScoreRootCauseOHLCV")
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

    required = [
        "symbol", "open_time_us",
        "log_return_1m", "return_zscore_5m"
    ]

    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"Missing columns: {missing}")

    candidates = {
        "open": ["open", "open_price"],
        "high": ["high", "high_price"],
        "low": ["low", "low_price"],
        "close": ["close", "close_price"],
        "volume": ["volume", "base_volume"],
        "quote_volume": ["quote_volume", "quote_volume_usdt"],
        "number_of_trades": ["number_of_trades", "trade_count"],
    }

    available = {}

    for canonical, alternatives in candidates.items():
        actual = next(
            (c for c in alternatives if c in df.columns),
            None
        )
        if actual:
            available[canonical] = actual

    print("AVAILABLE SOURCE FIELDS:")
    print(json.dumps(available, indent=2))

    fields = [
        F.col("open_time_us").alias("open_time_us"),
        F.col("log_return_1m").alias("log_return_1m")
    ]

    for canonical, actual in available.items():
        fields.append(F.col(actual).alias(canonical))

    w = (
        Window.partitionBy("symbol")
        .orderBy("open_time_us")
        .rowsBetween(-5, 0)
    )

    diagnosed = (
        df.withColumn(
            "_window",
            F.sort_array(
                F.collect_list(F.struct(*fields)).over(w)
            )
        )
        .filter(F.col("return_zscore_5m").isNull())
    )

    rows = diagnosed.select(
        "symbol", "open_time_us", "_window"
    ).collect()

    results = []

    for row in rows:
        history = [
            r.asDict(recursive=True)
            for r in row["_window"]
        ]

        previous = history[:-1]

        returns = [
            float(r["log_return_1m"])
            for r in previous
            if r["log_return_1m"] is not None
        ]

        closes = [r.get("close") for r in previous]
        volumes = [r.get("volume") for r in previous]
        trades = [r.get("number_of_trades") for r in previous]

        all_zero_returns = (
            len(returns) == 5
            and all(v == 0.0 for v in returns)
        )

        flat_close = (
            len(closes) == 5
            and all(v is not None for v in closes)
            and len(set(closes)) == 1
        )

        no_volume = (
            len(volumes) == 5
            and all(v is not None and float(v) == 0
                    for v in volumes)
        )

        no_trades = (
            len(trades) == 5
            and all(v is not None and int(v) == 0
                    for v in trades)
        )

        if len(returns) < 5:
            reason = "INSUFFICIENT_HISTORY"
        elif flat_close and no_volume and no_trades:
            reason = "FLAT_PRICE_NO_TRADING"
        elif flat_close:
            reason = "FLAT_CLOSE_WITH_PRICE_ACTIVITY"
        elif all_zero_returns:
            reason = "ZERO_RETURNS_CLOSE_MISMATCH"
        else:
            reason = "OTHER_CONSTANT_OR_NUMERICAL_CASE"

        timestamp = datetime.fromtimestamp(
            row["open_time_us"] / 1_000_000,
            timezone.utc
        ).isoformat()

        results.append({
            "symbol": row["symbol"],
            "timestamp_utc": timestamp,
            "reason": reason,
            "previous_5_candles": history[:-1],
            "current_candle": history[-1],
            "previous_returns": returns,
            "previous_closes": closes,
            "all_zero_returns": all_zero_returns,
            "flat_close": flat_close,
            "no_volume": no_volume,
            "no_trades": no_trades
        })

    summary = {}

    for item in results:
        symbol = item["symbol"]
        reason = item["reason"]
        summary.setdefault(symbol, {})
        summary[symbol][reason] = (
            summary[symbol].get(reason, 0) + 1
        )

    print("\n========== ROOT CAUSE SUMMARY ==========")
    print(json.dumps(summary, indent=2))

    print("\n========== SAMPLE RECORDS ==========")

    for item in results[:8]:
        print(json.dumps(item, indent=2, default=str))

    report = {
        "investigation": "return_zscore_5m",
        "total_nulls": len(results),
        "available_fields": available,
        "summary": summary,
        "records": results,
        "status": "COMPLETED"
    }

    output = Path(
        "/home/jovyan/work/docs/feature_engineering/"
        "return_zscore_5m_root_cause.json"
    )

    output.write_text(json.dumps(report, indent=2, default=str))

    print("\nREPORT:", output)
    print("ROOT_CAUSE_INVESTIGATION_COMPLETED")

finally:
    spark.stop()
