"""Shared Spark calculation against the independent NumPy one, on real archived candles."""
import unittest
from datetime import datetime, timezone
from pathlib import Path

try:
    from pyspark.sql import SparkSession
except ImportError as exc:  # pyspark lives in the Spark container
    raise unittest.SkipTest(f"Spark is not installed here: {exc}")
import numpy as np

from machine_learning.features.contract import FEATURES, WARMUP_MINUTES
from machine_learning.features.market_features import add_market_features, finite
from tests.audit_historical import DATA_ROOT
from tests.verify_history import engineer

COLUMNS = "symbol string, open_time timestamp, close double, base_volume double, trade_count long, taker_buy_base_asset_volume double"


class SharedFeatureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[1]").appName("SharedFeatureTests")
                     .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())
        path = next(iter(sorted((Path(DATA_ROOT) / "2025-12/BTCUSDT").glob("*.csv"))))
        cls.candles = np.loadtxt(path, delimiter=",", usecols=(0, 4, 5, 7, 8, 9), max_rows=400)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def calculate(self, candles):
        rows = [("BTCUSDT", datetime.fromtimestamp(r[0] / 1e6, timezone.utc), float(r[1]), float(r[2]), int(r[4]), float(r[5]))
                for r in candles]
        return add_market_features(self.spark.createDataFrame(rows, COLUMNS))

    def test_matches_independent_implementation(self):
        rows = self.calculate(self.candles).orderBy("open_time").collect()
        expected = engineer(self.candles.T)
        for name in FEATURES:
            actual = np.array([np.nan if r[name] is None else r[name] for r in rows], dtype=float)
            np.testing.assert_allclose(actual, expected[name], rtol=1e-6, atol=1e-9, err_msg=name)

    def test_warm_up_is_the_only_exclusion_and_a_gap_restarts_it(self):
        self.assertEqual(self.calculate(self.candles).filter(finite(FEATURES)).count(), 400 - WARMUP_MINUTES)
        missing = np.delete(self.candles, 200, axis=0)
        # 200 minutes before the gap, 199 after it, each with its own warm-up.
        self.assertEqual(self.calculate(missing).filter(finite(FEATURES)).count(),
                         (200 - WARMUP_MINUTES) + (199 - WARMUP_MINUTES))

    def test_the_future_never_changes_a_past_variable(self):
        """Direct leakage check: rows known at minute 300 do not move when later candles do."""
        cut, changed = 300, self.candles.copy()
        changed[cut:, 1:] = changed[cut:, 1:][::-1] * 1.05
        before, after = (self.calculate(c).orderBy("open_time").limit(cut).select(*FEATURES).collect()
                         for c in (self.candles, changed))
        self.assertEqual([tuple(r) for r in before], [tuple(r) for r in after])


if __name__ == "__main__":
    unittest.main()
