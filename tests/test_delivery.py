"""Mutate copies of archived observations to exercise the delivery audit."""
import unittest

from tests.verify_delivery import ARCHIVE, MIN, check_predictions, load, utc, verify


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        self.snapshot = load(ARCHIVE / "dashboard-snapshot.json")

    def test_archived_counts_and_outcomes(self):
        result = verify(self.snapshot, archived=True)
        self.assertEqual(result, dict(candles=1144, scores=62, alerts=6, holdout=1000,
                                      forecasts=24, recomputed_holdout=990))

    def test_invalid_reports(self):
        for table, field, value, reason in (
            ("candles", "data_origin", "live_stream", "provenance"),
            ("forecasts", "label", 1, "future observations"),
            ("forecasts", "decision_time", "2026-12-12T01:00:00Z", "clock"),
            ("holdout", "outcome_observed_at", "2026-11-30T15:40:00Z", "holdout window"),
            ("alerts", "alert_sources", "KMEANS", "payload"),
            ("scores", "anomaly_alert", True, "flag"),
        ):
            with self.subTest(table=table, field=field):
                row = self.snapshot[table]["rows"][0]
                self.snapshot[table]["rows"][0] = row | {field: value}
                with self.assertRaisesRegex(ValueError, reason):
                    verify(self.snapshot, archived=True)
                self.snapshot[table]["rows"][0] = row

    def test_wrong_metric(self):
        self.snapshot["metrics"]["test_random_forest"]["tp"] += 1
        with self.assertRaisesRegex(ValueError, "confusion matrix"):
            verify(self.snapshot, archived=True)

    def test_duplicate_candle(self):
        rows = self.snapshot["candles"]["rows"]
        rows.append(rows[0])
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            verify(self.snapshot, archived=True)

    def test_price_return_target_against_observed_closes(self):
        row = self.snapshot["holdout"]["rows"][5]
        symbol, stamp = row["symbol"], utc(row["open_time"])
        candles = {(r["symbol"], utc(r["open_time"])): r for r in self.snapshot["candles"]["rows"]}
        target = abs(candles[symbol, stamp + 5*MIN]["close"] / candles[symbol, stamp]["close"] - 1)
        meta = self.snapshot["metrics"] | {"target_kind": "return-1pct"}
        row.update(label_threshold=0.01, future_abs_return_5m=target, label=int(target >= 0.01))
        self.assertEqual(check_predictions(meta, {(symbol, stamp): row}, {}, candles, False), 1)
        row["future_abs_return_5m"] += 0.00001
        with self.assertRaisesRegex(ValueError, "Incorrect realized outcome"):
            check_predictions(meta, {(symbol, stamp): row}, {}, candles, False)
