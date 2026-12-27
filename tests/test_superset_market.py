import csv
import json
import tempfile
import unittest
from pathlib import Path

from monitoring.superset.market import HEADERS, create_dashboard, export, observations, utc

EVIDENCE = Path(__file__).resolve().parents[1] / "evidence/dashboard-snapshot.json"


class SupersetMarketTests(unittest.TestCase):
    def test_real_snapshot_counts_and_clocks(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "market.csv"
            # 1,144 candles x 6 measures, 62 scores x 3, 24 forecasts x 2 and the holdout points.
            self.assertEqual(export(EVIDENCE, path), 9098)
            with path.open(encoding="utf-8") as file:
                rows = list(csv.DictReader(file))
        self.assertFalse(any(r["data_origin"] == "live_stream" for r in rows))
        self.assertEqual(sum(float(r["value"]) for r in rows if r["measure"] == "anomaly"), 6)
        replay = [r for r in rows if r["data_origin"] == "historical_replay" and r["measure"] == "probability_5m"]
        self.assertEqual(len(replay), 24)
        first = json.loads(EVIDENCE.read_text(encoding="utf-8"))["forecasts"]["rows"][0]
        self.assertEqual(replay[0]["event_utc"], utc(first["decision_time"]))

    def test_missing_scores_are_never_treated_as_negatives(self):
        src = json.loads(EVIDENCE.read_text(encoding="utf-8"))
        rows = list(observations({"generated_at": src["generated_at"], "candles": src["candles"]}))
        self.assertEqual({r[3] for r in rows}, {"close_usdt", "base_volume", "open_usdt", "high_usdt", "low_usdt", "trade_count"})

    def test_invalid_timestamp_and_inconsistent_duplicate_rejected(self):
        with self.assertRaises(ValueError):
            utc("2026-08-16 09:21:00")
        src = json.loads(EVIDENCE.read_text(encoding="utf-8"))
        src["scores"]["rows"][0]["anomaly_alert"] = False
        src["alerts"]["rows"].append(src["scores"]["rows"][0])
        with self.assertRaises(ValueError):
            list(observations(src))

    def test_draft_api_requests_layout_and_origins(self):
        charts, layout = [], {}

        def request(method, path, **data):
            if (method, path) == ("GET", "dataset/7"):
                return {"result": {"columns": [{"column_name": col, "is_dttm": col == "event_utc"}
                                               for col in HEADERS]}}
            if (method, path) == ("POST", "dashboard/"):
                self.assertFalse(data["published"])
                return {"id": 13}
            if (method, path) == ("POST", "chart/"):
                self.assertEqual(data["datasource_id"], 7)
                self.assertEqual(data["dashboards"], [13])
                charts.append(json.loads(data["params"]))
                return {"id": len(charts)}
            self.assertEqual((method, path), ("PUT", "dashboard/13"))
            layout.update(json.loads(data["position_json"]))

        self.assertEqual(create_dashboard(request, 7), 13)
        self.assertEqual(len(charts), 8)
        self.assertEqual(len(layout["GRID_ID"]["children"]), 4)
        for i, chart in enumerate(charts, 1):
            self.assertEqual(layout[f"CHART-{i}"]["meta"]["chartId"], i)
            self.assertEqual(chart["groupby"], ["data_origin"])
            self.assertEqual(chart["time_grain_sqla"], "PT1M")
