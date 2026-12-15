import json
import tempfile
from datetime import datetime, timezone
from pathlib import Path
import unittest

from monitoring.metrics_server import text_metrics


class GrafanaMetricsTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "snapshot.json"
        self.now = datetime(2026, 12, 14, 14, 20, tzinfo=timezone.utc)

    def metrics(self, candles=(), forecasts=(), scores=()):
        data = {"generated_at": "2026-12-14T14:19:30Z"}
        for name, rows in (("candles", candles), ("forecasts", forecasts), ("scores", scores)):
            data[name] = {"delta_version": 1, "rows": rows}
        self.path.write_text(json.dumps(data))
        return text_metrics(self.path, self.now)

    def candle(self, origin, close, minute):
        return {"data_origin": origin, "symbol": "BTCUSDT", "close": close,
                "open_time": f"2026-12-14T14:{minute}:00Z", "base_volume": 4, "trade_count": 5}

    def forecast(self, origin, end):
        return {"data_origin": origin, "symbol": "BTCUSDT",
                "decision_time": "2026-12-14T14:19:00Z", "target_end_time": end,
                "probability_high_volatility": 0.45, "predict_high_volatility": True}

    def test_no_file_and_no_live_data_make_no_forecast(self):
        self.assertEqual(text_metrics(self.path), "binance_snapshot_available 0\n")
        metrics = self.metrics(
            [self.candle("historical_replay", 90, "19")],
            [self.forecast("historical_replay", "2026-12-14T14:24:00Z")])
        self.assertNotIn("binance_live_", metrics)

    def test_latest_live_row_excludes_replay_and_records_actual_horizon(self):
        metrics = self.metrics(
            [self.candle("live_stream", 100, "17"), self.candle("historical_replay", 800, "19"),
             self.candle("live_stream", 120, "18")],
            [self.forecast("live_stream", "2026-12-14T14:24:00Z")])
        self.assertIn('binance_live_close_usdt{symbol="BTCUSDT"} 120.0', metrics)
        self.assertIn('binance_live_candle_age_seconds{symbol="BTCUSDT"} 60.0', metrics)
        self.assertIn('binance_live_forecast_probability{symbol="BTCUSDT"} 0.45', metrics)
        self.assertIn('binance_live_forecast_target_timestamp_seconds{symbol="BTCUSDT"}', metrics)

    def test_wrong_horizon_is_rejected(self):
        with self.assertRaises(ValueError):
            self.metrics(forecasts=[self.forecast("live_stream", "2026-12-14T14:25:00Z")])

    def test_realized_forecast_clock_uses_outcome_due_at(self):
        row = self.forecast("live_stream", "2026-12-14T14:23:00Z")
        row["outcome_due_at"] = "2026-12-14T14:24:00Z"
        metrics = self.metrics(forecasts=[row])
        expected = datetime.fromisoformat("2026-12-14T14:24:00+00:00").timestamp()
        self.assertIn(
            f'binance_live_forecast_target_timestamp_seconds{{symbol="BTCUSDT"}} {expected}',
            metrics,
        )

    def test_realized_forecast_rejects_wrong_observation_due_time(self):
        row = self.forecast("live_stream", "2026-12-14T14:23:00Z")
        row["outcome_due_at"] = "2026-12-14T14:25:00Z"
        with self.assertRaises(ValueError):
            self.metrics(forecasts=[row])
