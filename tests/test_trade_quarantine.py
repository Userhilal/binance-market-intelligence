"""Silver stage on real Bronze messages: invalid trades are isolated, repeats are ignored.

Messages are read from the local lakehouse; two are damaged on purpose and
everything is written to a temporary folder.
"""
import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

try:
    from pyspark.sql import SparkSession, functions as F
except ImportError as exc:  # pyspark lives in the Spark container
    raise unittest.SkipTest(f"Spark is not installed here: {exc}")

ROOT = Path(__file__).resolve().parents[1]
BRONZE = Path("/home/jovyan/lakehouse/bronze/binance_trades_realtime_v3")


@unittest.skipUnless(BRONZE.exists(), "needs trades already collected")
class TradeQuarantineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]").appName("TradeQuarantineTests")
                     .config("spark.jars.packages", "io.delta:delta-spark_2.13:4.0.0")
                     .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                     .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                     .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
                     .config("spark.databricks.delta.snapshotPartitions", "1")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        spec = importlib.util.spec_from_file_location("pipeline", ROOT / "streaming/spark/03_run_phase6_pipeline.py")
        cls.pipeline = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.pipeline)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_damaged_messages_are_isolated_and_a_retry_adds_nothing(self):
        columns = ["kafka_key", "raw_message", "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp"]
        files = sorted(BRONZE.glob("*.parquet"), key=lambda f: f.stat().st_size)
        rows = (self.spark.read.parquet(str(files[-1])).filter("is_valid_trade").select(*columns).limit(20).collect())
        self.assertEqual(len(rows), 20)
        damaged = [row.asDict() for row in rows]
        damaged[0]["raw_message"] = json.dumps(json.loads(damaged[0]["raw_message"]) | {"price": "0"})
        damaged[1]["raw_message"] = damaged[1]["raw_message"][:40]
        repeated = damaged[2] | {"kafka_offset": damaged[2]["kafka_offset"] + 10**9}
        raw = self.spark.createDataFrame([[row[c] for c in columns] for row in (*damaged, repeated)],
                                         self.spark.read.parquet(str(files[-1])).select(*columns).schema)
        checked = self.pipeline._validate_trades(raw, "live_stream").persist()
        statuses = {r.parse_status: r["count"] for r in checked.groupBy("parse_status").count().collect()}
        self.assertEqual(statuses, {"VALID": 19, "INVALID_TRADE_FIELDS": 1, "INVALID_JSON_OR_SCHEMA": 1})
        with tempfile.TemporaryDirectory() as folder:
            silver = f"{folder}/silver"
            self.pipeline._ensure_delta_table(self.spark, silver, self.pipeline.SILVER_SCHEMA)
            for attempt in range(2):  # a restarted micro-batch is replayed in full
                self.pipeline._process_silver_batch(self.spark, checked, attempt, silver)
                stored = self.spark.read.format("delta").load(silver)
                self.assertEqual(stored.count(), 18)
                self.assertEqual(stored.select("symbol", "trade_id").distinct().count(), 18)
                isolated = self.spark.read.format("delta").load(silver + "_quarantine")
                self.assertEqual(isolated.count(), 2)
                self.assertEqual(isolated.filter(F.col("quarantined_at_utc").isNull()).count(), 0)


if __name__ == "__main__":
    unittest.main()
