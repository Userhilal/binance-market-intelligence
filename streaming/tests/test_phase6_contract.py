import json
import math
from pathlib import Path
import unittest

from streaming.common.phase6_contract import (
    BASE_FEATURES,
    ML_FEATURES,
    SIGNED_LOG_FEATURES,
    combine_alerts,
    signed_log1p,
    transform_model_row,
)


class Phase6FeatureContractTests(unittest.TestCase):
    def test_one_contract_of_21_variables(self):
        self.assertEqual(len(BASE_FEATURES), 21)
        self.assertEqual(len(set(BASE_FEATURES)), 21)
        root = Path(__file__).resolve().parents[2]
        audit = json.loads((root / "docs/feature_engineering/feature_audit.json").read_text(encoding="utf-8"))
        self.assertEqual(BASE_FEATURES, audit["feature_columns"])
        risk = json.loads((root / "models/volatility_risk/metrics.json").read_text(encoding="utf-8"))
        self.assertEqual(BASE_FEATURES, risk["features"])
        preparation = json.loads((root / "docs/anomaly_detection/phase4_preparation_audit.json").read_text(encoding="utf-8"))
        self.assertEqual(BASE_FEATURES, preparation["model_input_features"])
        self.assertEqual(ML_FEATURES, [f"ml__{name}" for name in BASE_FEATURES])

    def test_signed_log1p_preserves_sign(self):
        self.assertAlmostEqual(signed_log1p(9.0), math.log(10.0))
        self.assertAlmostEqual(signed_log1p(-9.0), -math.log(10.0))
        self.assertEqual(signed_log1p(0.0), 0.0)

    def test_model_row_uses_exact_feature_order_and_transforms(self):
        row = {name: 1.0 for name in BASE_FEATURES}
        values = transform_model_row(row)
        self.assertEqual(len(values), 21)
        for name, value in zip(BASE_FEATURES, values):
            self.assertAlmostEqual(value, math.log(2.0) if name in SIGNED_LOG_FEATURES else 1.0)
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
