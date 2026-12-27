"""Spark tests on synthetic fixtures; no fixture is a market observation."""
import sys
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pyspark.sql import SparkSession, functions as F
from machine_learning.forecast.volatility import add_features, FEATURES
from machine_learning.forecast.contract import classify_target, RETURN_TARGET


class ForwardLabelTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.appName('SyntheticForwardLabelTests').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def frame(self, final_close, omit=None):
        rows = [dict(symbol=s, open_time=datetime(2025, 1, 1) + timedelta(minutes=i),
                     close=100.0 if i != 5 else final_close, base_volume=10.0, trade_count=10,
                     taker_buy_base_asset_volume=5.0,taker_buy_ratio=0.5) for s in ('BTCUSDT', 'ETHUSDT') for i in range(6) if i != omit]
        return self.spark.createDataFrame(rows)

    def test_exact_boundary_both_signs_and_below(self):
        for price, label in ((101.0, 1), (99.0, 1), (100.999, 0)):
            with self.subTest(price=price):
                result = add_features(self.frame(price), labels=True).filter("open_time = timestamp'2025-01-01 00:00:00'")
                result = result.withColumn('label', classify_target(RETURN_TARGET, F.col('future_rv_5m'), F.col('future_abs_return_5m'), F.lit(0.01)).cast('int'))
                actual = result.collect()
                self.assertEqual(len(actual), 2)
                for row in actual:
                    self.assertEqual(row.label, label)
                    self.assertEqual((row.outcome_due_at - row.decision_time).total_seconds(), 300)

    def test_gap_and_incomplete_horizon_have_no_label_value(self):
        result = add_features(self.frame(101.0, omit=3), labels=True)
        self.assertEqual(result.filter(F.col('future_abs_return_5m').isNotNull()).count(), 0)
        self.assertEqual(result.filter(F.col('future_rv_5m').isNotNull()).count(), 0)

    def test_expired_catchup_clears_latest_without_loading_rf(self):
        from machine_learning.forecast.score import main as score
        old=datetime.now(timezone.utc).replace(second=0,microsecond=0)-timedelta(days=1)
        frame=self.spark.createDataFrame([dict(symbol=s,open_time=old,close=100.0,
            base_volume=10.0,trade_count=10,taker_buy_base_asset_volume=5.0,taker_buy_ratio=0.5,data_origin="live_stream")
            for s in ("BTCUSDT","ETHUSDT")])
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);metrics=root/"metrics.json";output=root/"forecast";ledger=root/"ledger"
            metrics.write_text(json.dumps(dict(features=FEATURES,target_kind=RETURN_TARGET)),encoding="utf-8")
            cache={}
            count=score(["--candles-path","/unused-synthetic-fixture","--model-path","/missing-model-must-not-be-loaded",
                "--metrics",str(metrics),"--output-path",str(output),"--ledger-path",str(ledger)],
                session=self.spark,candles_frame=frame,model_cache=cache)
            self.assertEqual(count,0)
            self.assertEqual(cache,{})
            self.assertFalse(ledger.exists())
            saved=self.spark.read.format("delta").load(str(output))
            self.assertEqual(saved.count(),0)
            self.assertIn("recorded_at_utc",saved.columns)

    def test_missing_context_skips_empty_ledger_writes(self):
        from machine_learning.forecast.score import main as score
        from pyspark.ml.functions import array_to_vector
        class EmptyInputModel:
            uid="synthetic-empty-input"
            def transform(self,frame):
                return frame.withColumn("probability",array_to_vector(F.array(F.lit(0.9),F.lit(0.1))))
        latest=datetime.now(timezone.utc).replace(second=0,microsecond=0)-timedelta(minutes=1)
        frame=self.spark.createDataFrame([dict(symbol=s,open_time=latest-timedelta(minutes=i),
            close=100.0,base_volume=10.0,trade_count=10,taker_buy_base_asset_volume=5.0,taker_buy_ratio=0.5,data_origin="live_stream")
            for s in ("BTCUSDT","ETHUSDT") for i in range(6)])
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);meta=root/"metrics.json";output=root/"forecast";ledger=root/"ledger"
            meta.write_text(json.dumps(dict(features=FEATURES,target_kind=RETURN_TARGET,model_uid=EmptyInputModel.uid,
                prediction_threshold_selected_on_validation=0.04,
                thresholds_training_only={s:dict(fixed_abs_return_5m=0.01) for s in ("BTCUSDT","ETHUSDT")})),encoding="utf-8")
            result=score(["--candles-path","/unused-synthetic-fixture","--model-path","/unused-synthetic-model",
                "--metrics",str(meta),"--output-path",str(output),"--ledger-path",str(ledger)],
                session=self.spark,candles_frame=frame,model_instance=EmptyInputModel())
            self.assertEqual(result,0)
            self.assertFalse(ledger.exists())
            self.assertEqual(self.spark.read.format("delta").load(str(output)).count(),0)

    def test_future_price_does_not_change_current_features(self):
        a = add_features(self.frame(101.0)).filter("open_time = timestamp'2025-01-01 00:04:00'").orderBy('symbol').collect()
        b = add_features(self.frame(150.0)).filter("open_time = timestamp'2025-01-01 00:04:00'").orderBy('symbol').collect()
        self.assertEqual(a, b)


if __name__ == '__main__':
    unittest.main()
