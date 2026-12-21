"""Read-only: how late do live trades reach Gold, relative to the watermark? Never run beside Live.

The Gold query drops a trade whose event time is older than (max event time seen in earlier
batches - watermark delay). Silver records one silver_processed_at_utc per micro-batch, so for
each Silver batch the earlier maximum is known. Gold may merge several Silver batches, so this
estimate is conservative (it can only overcount late trades). Also checks the forecast ledger
for duplicate keys. Usage (inside the Spark container, live stopped):
  bash scripts/spark_batch.sh diagnostics/measure_event_lateness.py --hours 6
"""
import argparse
import json

from pyspark.sql import SparkSession, Window, functions as F

LAKE = "/home/jovyan/lakehouse"


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--silver-path", default=LAKE + "/silver/binance_trades_realtime_v3")
    p.add_argument("--ledger-path", default=LAKE + "/gold/binance_volatility_forecast_ledger_return-1pct-v1")
    p.add_argument("--hours", type=int, default=6)
    a = p.parse_args()
    spark = SparkSession.builder.appName("measure-event-lateness").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    silver = (spark.read.format("delta").load(a.silver_path)
              .where(F.col("silver_processed_at_utc") > F.expr(f"current_timestamp() - INTERVAL {a.hours} HOURS")))
    batches = (silver.groupBy("silver_processed_at_utc").agg(F.max("trade_timestamp_utc").alias("batch_max")))
    prior = Window.orderBy("silver_processed_at_utc").rowsBetween(Window.unboundedPreceding, -1)
    batches = batches.withColumn("prior_max", F.max("batch_max").over(prior))
    late = (silver.join(batches.select("silver_processed_at_utc", "prior_max"), "silver_processed_at_utc")
            .withColumn("lateness_s", F.col("prior_max").cast("double") - F.col("trade_timestamp_utc").cast("double")))
    row = late.agg(F.count("*").alias("trades"),
                   *[F.sum((F.col("lateness_s") > s).cast("int")).alias(f"later_than_{s}s") for s in (10, 20, 30, 45, 60, 90, 120)],
                   F.expr("percentile_approx(lateness_s, array(0.5, 0.99, 0.999, 1.0))").alias("lateness_p50_p99_p999_max"),
                   F.min("trade_timestamp_utc").alias("from"), F.max("trade_timestamp_utc").alias("to")).first().asDict()
    minutes = (late.where(F.col("lateness_s") > 30)
               .select(F.date_trunc("minute", "trade_timestamp_utc").alias("m")).distinct().count())
    ledger = spark.read.format("delta").load(a.ledger_path)
    duplicates = ledger.groupBy("symbol", "open_time", "model_uid", "target_kind").count().where("count > 1").count()
    row.update(minutes_with_trades_later_than_30s=minutes, ledger_rows=ledger.count(), ledger_duplicate_keys=duplicates)
    print("EVENT_LATENESS", json.dumps(row, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
