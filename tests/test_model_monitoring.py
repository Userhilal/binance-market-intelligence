"""Drift index, exporter metrics and realized performance, on hand-checkable values."""
import json
import math
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from machine_learning.common.drift import psi, shares
from monitoring.metrics_server import text_metrics

NOW = datetime(2026, 12, 26, 23, 0, tzinfo=timezone.utc)


class DriftTests(unittest.TestCase):
    def test_identical_and_shifted_shares(self):
        self.assertEqual(psi([0.5, 0.5], [0.5, 0.5]), 0)
        self.assertAlmostEqual(psi([0.5, 0.5], [0.8, 0.2]), 0.3 * math.log(1.6) - 0.3 * math.log(0.4))
        self.assertTrue(math.isfinite(psi([0.5, 0.5], [1.0, 0.0])))

    def test_shares_put_an_edge_value_in_the_upper_interval(self):
        self.assertEqual(list(shares([0, 1, 1, 2], [1, 2])), [0.25, 0.5, 0.25])
        for bad in ([], [float("nan")]):
            with self.assertRaises(ValueError):
                shares(bad, [1])

    def test_saved_reference_covers_every_variable(self):
        path = Path(__file__).resolve().parents[1] / "models/monitoring_reference.json"
        reference = json.loads(path.read_text(encoding="utf-8"))
        for known in reference["symbols"].values():
            self.assertEqual(len(known), 24)  # 21 variables, two anomaly scores, one risk score
            for values in known.values():
                self.assertEqual(len(values["shares"]), len(values["edges"]) + 1)
                self.assertAlmostEqual(sum(values["shares"]), 1)


class ExporterTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)

    def test_stream_state_throughput_and_missing_values(self):
        query = {"active": True, "rows_per_second": 40.5, "batch_ms": 1500, "late_rows": 0, "kafka_messages_behind": None}
        (self.folder / "stream-health.json").write_text(json.dumps({
            "state": "running", "timestamp": "2026-12-26T22:59:50+00:00", "started_at": "2026-12-26T22:00:00+00:00",
            "queries": {"binance_phase6_kafka_to_bronze": query}}))
        metrics = text_metrics(self.folder / "snapshot.json", NOW)
        for expected in ('binance_stream_active{query="binance_phase6_kafka_to_bronze"} 1.0', "binance_stream_health_age_seconds 10.0",
                         'binance_stream_input_rows_per_second{query="binance_phase6_kafka_to_bronze"} 40.5',
                         'binance_stream_batch_duration_ms{query="binance_phase6_kafka_to_bronze"} 1500.0'):
            self.assertIn(expected, metrics)
        self.assertNotIn("kafka_messages_behind", metrics)

    def test_model_report_and_unreadable_file(self):
        entry = {"rows": {"features": 120}, "psi": {"taker_buy_ratio": 0.12}, "alert_rate": {"zscore_rule": 0.02},
                 "risk_predicted_rate": 0.0, "risk_performance": {"rows": 99, "positives": 0, "accuracy": 1.0, "recall": None}}
        path = self.folder / "model-monitoring.json"
        report = {"generated_at": "2026-12-26T22:55:00+00:00", "minimum_rows": 100, "symbols": {"BTCUSDT": entry},
                  "quarantine": {"candles": 6}}
        path.write_text(json.dumps(report))
        metrics = text_metrics(self.folder / "snapshot.json", NOW)
        self.assertIn('binance_model_psi{symbol="BTCUSDT",variable="taker_buy_ratio"} 0.12', metrics)
        self.assertIn('binance_quarantined_records{kind="candles"} 6.0', metrics)
        self.assertIn('measure="rows"} 99.0', metrics)
        self.assertNotIn("accuracy", metrics)  # hidden until 100 verified forecasts
        entry["risk_performance"]["rows"] = 100
        path.write_text(json.dumps(report))
        metrics = text_metrics(self.folder / "snapshot.json", NOW)
        self.assertIn('measure="accuracy"} 1.0', metrics)
        self.assertNotIn("recall", metrics)
        path.write_text("{")
        self.assertEqual(text_metrics(self.folder / "snapshot.json", NOW), "binance_snapshot_available 0\n")


class RealizedPerformanceTests(unittest.TestCase):
    def test_only_timely_complete_forecasts_count(self):
        try:
            from monitoring.model_monitor import performance, realized
        except ImportError as exc:  # pyspark lives in the Spark container
            raise unittest.SkipTest(f"Spark is not installed here: {exc}")
        start = datetime(2026, 12, 26, 12, 0)
        row = dict(symbol="BTCUSDT", open_time=start, outcome_due_at=start + timedelta(minutes=6),
                   recorded_at_utc=start + timedelta(minutes=4), probability_high_volatility=0.8,
                   predict_high_volatility=True)
        closes = {("BTCUSDT", start + timedelta(minutes=i)): 100.0 for i in range(5)}
        self.assertEqual(realized([row], closes), [])  # t+5 not observed yet
        closes["BTCUSDT", start + timedelta(minutes=5)] = 101.0
        self.assertEqual(realized([row], closes), [(0.8, True, True)])
        self.assertEqual(realized([row | {"recorded_at_utc": row["outcome_due_at"]}], closes), [])
        self.assertEqual(performance([(0.8, True, True), (0.1, False, False)])["f1"], 1)


if __name__ == "__main__":
    unittest.main()
