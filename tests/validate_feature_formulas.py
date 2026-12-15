import csv
import math
import json
import statistics as st
from pathlib import Path
from itertools import islice
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F

root = Path("/home/jovyan/work")
raw = root / "data/raw/binance/spot/klines/1m/monthly"

spark = (
    SparkSession.builder
    .appName("IndependentFeatureValidation")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

def ratio(a, b):
    return a / b if b > 0 else None

def change(a, b):
    r = ratio(a, b)
    return None if r is None else r - 1

def rolling(values, i, n):
    history = values[max(0, i-n):i]
    if len(history) != n or None in history:
        return None, None

    sd = st.stdev(history)
    z = (
        (values[i] - st.mean(history)) / sd
        if sd > 0 and values[i] is not None
        else None
    )
    return sd, z

def matches(a, b):
    if a is None or b is None:
        return a is None and b is None
    return math.isclose(
        float(a), float(b),
        rel_tol=1e-6, abs_tol=1e-9
    )

expected = {}

try:
    for symbol in ("BTCUSDT", "ETHUSDT"):
        for month in ("2025-12", "2026-05", "2026-11"):

            file = raw / month / symbol / f"{symbol}-1m-{month}.csv"

            with file.open() as f:
                rows = list(islice(csv.reader(f), 125))

            assert len(rows) == 125

            times = [int(r[0]) for r in rows]
            close = [float(r[4]) for r in rows]
            volume = [float(r[5]) for r in rows]
            trades = [int(r[8]) for r in rows]
            taker = [float(r[9]) for r in rows]

            assert all(
                b-a == 60000000
                for a,b in zip(times, times[1:])
            )

            returns = [None] + [
                math.log(close[i] / close[i-1])
                for i in range(1, len(rows))
            ]

            indices = (
                [0,1,5,6,15,16,60,61,90,124]
                if month == "2025-12"
                else [61,90,124]
            )

            for i in indices:
                h = datetime.fromtimestamp(
                    times[i] // 1000000,
                    timezone.utc
                ).hour

                r = returns[i]

                features = {
                    "simple_return_1m":
                        change(close[i], close[i-1]) if i else None,
                    "log_return_1m": r,
                    "abs_log_return":
                        abs(r) if r is not None else None,
                    "volume_change_1m":
                        change(volume[i], volume[i-1]) if i else None,
                    "trades_change_1m":
                        change(trades[i], trades[i-1]) if i else None,
                    "taker_buy_ratio": ratio(taker[i], volume[i]),
                    "hour_utc": h,
                    "hour_sin": math.sin(2*math.pi*h/24),
                    "hour_cos": math.cos(2*math.pi*h/24)
                }

                for n in (5,15,60):
                    sd, rz = rolling(returns, i, n)
                    _, vz = rolling(volume, i, n)
                    _, tz = rolling(trades, i, n)

                    features.update({
                        f"volatility_{n}m": sd,
                        f"return_zscore_{n}m": rz,
                        f"volume_zscore_{n}m": vz,
                        f"trades_zscore_{n}m": tz
                    })

                assert len(features) == 21
                expected[(symbol, times[i])] = features

    df = spark.read.format("delta").load(
        "/home/jovyan/lakehouse/silver/market_features"
    )

    columns = list(next(iter(expected.values())))
    timestamps = sorted({key[1] for key in expected})

    actual = (
        df.filter(F.col("open_time_us").isin(timestamps))
        .select("symbol", "open_time_us", *columns)
        .collect()
    )

    assert len(actual) == len(expected)

    errors = []
    total = 0
    seen = set()

    for row in actual:
        key = (row["symbol"], row["open_time_us"])
        assert key in expected and key not in seen
        seen.add(key)

        for name, value in expected[key].items():
            total += 1
            if not matches(row[name], value):
                errors.append({
                    "symbol": key[0],
                    "timestamp_us": key[1],
                    "feature": name,
                    "delta": row[name],
                    "recomputed": value
                })

    assert seen == set(expected)

    report = {
        "sample_rows": len(actual),
        "comparisons": total,
        "passed": total-len(errors),
        "mismatches": errors,
        "status": "PASS" if not errors else "FAIL"
    }

    path = root / "docs/feature_engineering/independent_validation.json"
    path.write_text(json.dumps(report, indent=2))

    print("Real sample rows:", len(actual))
    print("Feature comparisons:", total)
    print("Passed:", total-len(errors))
    print("Mismatches:", len(errors))

    for error in errors[:20]:
        print(error)

    assert not errors, "FEATURE_FORMULA_MISMATCH"
    print("INDEPENDENT_FEATURE_VALIDATION_PASSED")

finally:
    spark.stop()
