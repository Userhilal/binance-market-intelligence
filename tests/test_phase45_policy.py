"""Unit tests for the Phase 4/5 anomaly policy (standard library only)."""

import math
import unittest

from machine_learning.common.anomaly_policy import (
    rule_signals,
    signed_log1p,
    temporal_split,
)


class TestAnomalyPolicy(unittest.TestCase):
    def test_signed_log_preserves_sign_and_compresses(self):
        self.assertAlmostEqual(signed_log1p(0.0), 0.0)
        self.assertGreater(signed_log1p(100.0), 0.0)
        self.assertLess(signed_log1p(-100.0), 0.0)
        self.assertAlmostEqual(
            signed_log1p(-100.0), -math.log1p(100.0)
        )

    def test_extreme_price_override(self):
        result = rule_signals(-62.5, 0.0, 0.0, 0.0, 0.0)
        self.assertEqual(result, (1, 0, 0, 1))

    def test_two_signal_families_trigger_alert(self):
        result = rule_signals(5.0, 5.2, 2.0, 5.5, 1.0)
        self.assertEqual(result, (1, 1, 1, 1))

    def test_one_non_extreme_signal_does_not_trigger(self):
        result = rule_signals(1.0, 5.0, 1.0, 1.0, 1.0)
        self.assertEqual(result, (0, 1, 0, 0))

    def test_short_window_return_zscore_is_not_an_input(self):
        # The function has no 5m-return-Z-score parameter by design.
        result = rule_signals(2.0, 1.0, 1.0, 1.0, 1.0)
        self.assertEqual(result, (0, 0, 0, 0))

    def test_chronological_split(self):
        minute_us = 60_000_000
        minimum = 0
        maximum = 999 * minute_us
        self.assertEqual(temporal_split(10 * minute_us, minimum, maximum), "train")
        self.assertEqual(temporal_split(750 * minute_us, minimum, maximum), "validation")
        self.assertEqual(temporal_split(950 * minute_us, minimum, maximum), "test")


if __name__ == "__main__":
    unittest.main()
