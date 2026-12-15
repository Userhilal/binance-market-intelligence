from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F

path = "/home/jovyan/lakehouse/gold/binance_candles_1m_v3"

spark = SparkSession.builder.appName("LiveCandleDiagnostic").getOrCreate()

df = spark.read.format("delta").load(path)

print("\nSCHEMA")
df.printSchema()

def epoch(v):
    if isinstance(v, datetime):
        if v.tzinfo is None:
            v = v.replace(tzinfo=timezone.utc)
        return v.timestamp()
    if isinstance(v, (int, float)):
        x = float(v)
        return x / 1000 if x > 1e12 else x
    s = str(v).replace("Z", "+00:00")
    return datetime.fromisoformat(s).timestamp()

for symbol in ("BTCUSDT", "ETHUSDT"):
    print("\n==========", symbol, "==========")
    part = df.filter(F.col("symbol") == symbol)

    times = part.select("open_time").distinct() \
        .orderBy(F.col("open_time").desc()).limit(180).collect()

    values = [epoch(r["open_time"]) for r in times]
    print("RECENT DISTINCT CANDLES:", len(values))

    consecutive = 1 if values else 0
    for i in range(1, len(values)):
        if abs((values[i-1] - values[i]) - 60) < 1:
            consecutive += 1
        else:
            break

    print("LATEST OPEN TIME:", times[0]["open_time"] if times else "NONE")
    print("CONSECUTIVE MINUTES:", consecutive)

    part.orderBy(F.col("open_time").desc()).limit(5).show(
        truncate=False
    )

spark.stop()
