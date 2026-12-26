"""Exercise the two target definitions and verify the archived forecast contract."""
import json
import math
import unittest
from datetime import datetime, timedelta
from pathlib import Path

from machine_learning.forecast.contract import (
    DEFAULT_TARGET, HORIZON, REALIZED_TARGET, RETURN_TARGET, RETURN_THRESHOLD,
    classification_metrics, classify_target,
)
from tests.verify_delivery import check_metrics

ROOT = Path(__file__).resolve().parents[1]


class ForecastContractTests(unittest.TestCase):
    def test_one_percent_boundary_is_inclusive(self):
        for move, expected in ((0.00999, False), (0.01, True), (0.01001, True)):
            self.assertEqual(classify_target(RETURN_TARGET, None, move, RETURN_THRESHOLD), expected)

    def test_reference_architecture_target_and_saved_model(self):
        self.assertEqual((DEFAULT_TARGET, RETURN_THRESHOLD, HORIZON), (RETURN_TARGET, 0.01, 5))
        report = json.loads((ROOT / "models/volatility_risk/metrics.json").read_text(encoding="utf-8"))
        self.assertEqual(report["target_kind"], RETURN_TARGET)
        self.assertEqual({v["fixed_abs_return_5m"] for v in report["thresholds_training_only"].values()}, {0.01})
        check_metrics(report)
        stages = sorted((ROOT / "models/volatility_risk/model/stages").iterdir())
        self.assertIn("RandomForestClassifier", stages[-1].name)

    def test_realized_threshold_is_strict(self):
        self.assertFalse(classify_target(REALIZED_TARGET, 0.001, None, 0.001))
        self.assertTrue(classify_target(REALIZED_TARGET, 0.002, None, 0.001))
        with self.assertRaises(ValueError):
            classify_target("unknown", 0, 0, 0)

    def test_metric_edge_cases(self):
        result = classification_metrics(dict(rows=10, positives=2, tp=0, fp=0, fn=2))
        self.assertEqual(result["accuracy"], 0.8)
        self.assertEqual(result["prevalence"], 0.2)
        self.assertIsNone(result["precision"])
        self.assertEqual(result["f1"], 0)
        with self.assertRaises(ValueError):
            classification_metrics(dict(rows=1, positives=3, tp=2, fp=0, fn=1))

    def test_published_test_counts_and_metrics(self):
        report = json.loads((ROOT / "evidence/forecast-metrics.json").read_text(encoding="utf-8"))
        for name in ("test_random_forest", "test_recent_volatility_baseline"):
            saved = report[name]
            counts = {k: saved[k] for k in ("rows", "positives", "tp", "fp", "fn")}
            computed = classification_metrics(counts)
            self.assertEqual(saved["rows"], report["split_rows"]["test"])
            for measure in ("precision", "recall", "f1"):
                self.assertAlmostEqual(saved[measure], computed[measure])

    def test_observed_outcomes_and_decision_times(self):
        snapshot = json.loads((ROOT / "evidence/dashboard-snapshot.json").read_text(encoding="utf-8"))
        rows = snapshot["holdout"]["rows"]
        self.assertEqual({row["symbol"] for row in rows}, {"BTCUSDT", "ETHUSDT"})
        for row in rows:
            start, decision, target, observed = (
                datetime.fromisoformat(row[k].replace("Z", "+00:00"))
                for k in ("open_time", "decision_time", "target_end_time", "outcome_observed_at"))
            self.assertEqual(decision, start + timedelta(minutes=1))
            self.assertEqual(target, start + timedelta(minutes=HORIZON))
            self.assertEqual(observed, decision + timedelta(minutes=HORIZON))
            expected = classify_target(REALIZED_TARGET, row["future_rv_5m"], None, row["label_threshold"])
            self.assertEqual(row["label"], expected)
            p = row["probability_high_volatility"]
            self.assertTrue(math.isfinite(p) and 0 <= p <= 1)
            self.assertEqual(row["predict_high_volatility"],
                             p >= snapshot["metrics"]["prediction_threshold_selected_on_validation"])


if __name__ == "__main__":
    unittest.main()
