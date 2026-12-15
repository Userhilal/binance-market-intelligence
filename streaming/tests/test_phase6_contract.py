import ast
import math
from pathlib import Path
import unittest

from streaming.common.phase6_contract import (
    BASE_FEATURES,
    ML_FEATURES,
    combine_alerts,
    signed_log1p,
    transform_model_row,
)


class Phase6FeatureContractTests(unittest.TestCase):
    def test_feature_order_matches_phase5_contract(self):
        self.assertEqual(len(BASE_FEATURES), 17)
        self.assertEqual(ML_FEATURES[10], "ml__return_zscore_60m")
        preparation = Path(__file__).resolve().parents[2] / "machine_learning/preparation/01_prepare_detection_dataset.py"
        constants = {}
        for node in ast.parse(preparation.read_text(encoding="utf-8")).body:
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name) and target.id in ("BASE_FEATURE_COLUMNS", "BASE_FEATURES", "SIGNED_LOG_FEATURES"):
                        constants[target.id] = ast.literal_eval(node.value)
        expected = constants.get("BASE_FEATURE_COLUMNS", constants.get("BASE_FEATURES"))
        self.assertEqual(BASE_FEATURES, expected)
        from streaming.common.phase6_contract import SIGNED_LOG_FEATURES
        self.assertEqual(SIGNED_LOG_FEATURES, constants["SIGNED_LOG_FEATURES"])
        self.assertEqual(ML_FEATURES[0], "ml__log_return_1m")
        self.assertEqual(ML_FEATURES[-1], "ml__trades_zscore_60m")

    def test_signed_log1p_preserves_sign(self):
        self.assertAlmostEqual(signed_log1p(9.0), math.log(10.0))
        self.assertAlmostEqual(signed_log1p(-9.0), -math.log(10.0))
        self.assertEqual(signed_log1p(0.0), 0.0)

    def test_model_row_uses_exact_feature_order_and_transforms(self):
        row = {name: 1.0 for name in BASE_FEATURES}
        values = transform_model_row(row)
        self.assertEqual(len(values), 17)
        self.assertAlmostEqual(values[10], math.log(2.0))
        self.assertAlmostEqual(values[0], 1.0)
        self.assertAlmostEqual(values[2], math.log(2.0))
        self.assertAlmostEqual(values[-1], math.log(2.0))

    def test_model_row_rejects_non_finite_values(self):
        row = {name: 0.0 for name in BASE_FEATURES}
        row["volatility_60m"] = float("nan")
        with self.assertRaises(ValueError):
            transform_model_row(row)

    def test_alert_union_and_severity(self):
        self.assertEqual(combine_alerts(0, 0, 0), (False, "", "NONE"))
        self.assertEqual(combine_alerts(1, 0, 0), (True, "RULE", "HIGH"))
        self.assertEqual(
            combine_alerts(0, 1, 1),
            (True, "ISOLATION_FOREST | KMEANS", "HIGH"),
        )
        self.assertEqual(
            combine_alerts(0, 1, 0),
            (True, "ISOLATION_FOREST", "MEDIUM"),
        )


if __name__ == "__main__":
    unittest.main()
