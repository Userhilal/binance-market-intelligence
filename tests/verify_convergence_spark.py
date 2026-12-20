"""Spark integration tests using synthetic unit fixtures, never dashboard market data.
Run with bash scripts/spark_batch.sh tests/verify_convergence_spark.py.
"""
import importlib
import json
import sys
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import SparkSession
publisher = importlib.import_module('analytics.lakehouse.04_publish_unified_candles')


class ConvergenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.appName('SyntheticConvergenceTests').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def row(self, minute=0, close=100.0, origin='live_stream'):
        return dict(symbol='BTCUSDT', open_time=datetime(2025, 1, 1) + timedelta(minutes=minute),
                    open=100.0, high=120.0, low=90.0, close=close, base_volume=10.0,
                    quote_volume=1000.0, trade_count=10, taker_buy_base_asset_volume=5.0,
                    taker_buy_ratio=0.5, data_origin=origin)

    def frame(self, rows):
        return publisher.canonical(self.spark.createDataFrame(rows))

    def recovery(self, folder, rows):
        path = Path(folder) / 'recovery.jsonl'
        path.write_text('\n'.join(json.dumps({k: (v.isoformat() if isinstance(v, datetime) else v)
            for k, v in r.items() if k != 'data_origin'}) for r in rows), encoding='utf-8')
        return path

    def test_official_conflict_replaces_live_but_matching_live_keeps_lineage(self):
        rows = [self.row(), self.row(1)]
        with tempfile.TemporaryDirectory() as folder:
            path = self.recovery(folder, [self.row(close=101.0), self.row(1), self.row(3)])
            result, audit = publisher.with_recovery(self.spark, path, self.frame(rows))
            observed = {r.open_time.minute: r for r in result.collect()}
            self.assertEqual(set(observed), {0, 1, 3})  # gap at minute 2 retained
            self.assertEqual(observed[0].close, 101.0)
            self.assertEqual(observed[0].data_origin, 'exchange_backfill')
            self.assertEqual(observed[1].data_origin, 'live_stream')
            self.assertEqual(audit['overlap'], 2)
            self.assertEqual(audit['disagreements'], 1)

    def test_invalid_duplicate_and_open_candles_fail(self):
        for rows in ([self.row(), self.row()], [self.row(close=float('nan'))],
                     [self.row() | {'open_time': datetime(2099, 1, 1)}]):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                publisher.ensure_valid(self.frame(rows), 'test fixture')

    def test_recovery_is_pinned_after_file_replacement(self):
        with tempfile.TemporaryDirectory() as folder:
            path = self.recovery(folder, [self.row(close=100.0)])
            pinned = publisher.read_recovery(self.spark, path)
            self.recovery(folder, [self.row(close=101.0)])
            self.assertEqual(pinned.first().close, 100.0)

    def test_recovery_supports_live_candle_schema(self):
        from pyspark.sql import functions as F
        pipeline = importlib.import_module('streaming.spark.03_run_phase6_pipeline')
        with tempfile.TemporaryDirectory() as folder:
            path = self.recovery(folder, [self.row()])
            recovery = publisher.read_recovery(self.spark, path)
            aligned = (recovery.withColumn('close_time', F.col('close_time_exclusive'))
                       .withColumn('updated_at_utc', F.lit(None).cast('timestamp'))
                       .select(*pipeline.CANDLE_SCHEMA.fieldNames()))
            row = aligned.first()
            self.assertEqual(row.vwap, 100.0)
            self.assertEqual(row.data_origin, 'exchange_backfill')
            self.assertEqual((row.close_time-row.open_time).total_seconds(), 60)

    def test_publisher_priority_gaps_and_rerun(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            history, stream, output = [str(root / name) for name in ('history', 'stream', 'unified')]
            self.frame([self.row(origin='historical_exchange')]).write.format('delta').save(history)
            self.frame([self.row(close=101.0), self.row(3)]).write.format('delta').save(stream)
            args = ['--historical-path', history, '--stream-path', stream, '--output-path', output,
                    '--audit-json', str(root / 'audit.json')]
            for _ in range(2):
                publisher.main(args, session=self.spark)
                actual = self.spark.read.format('delta').load(output).orderBy('open_time').collect()
                self.assertEqual(len(actual), 2)
                self.assertEqual(actual[0].close, 100.0)
                self.assertEqual(actual[0].data_origin, 'historical_exchange')
                audit = json.loads((root / 'audit.json').read_text())
                self.assertEqual(audit['missing_minutes_preserved'], {'BTCUSDT': 2})
                self.assertEqual(audit['overlapping_keys_resolved'], 1)


if __name__ == '__main__':
    unittest.main()
