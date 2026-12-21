import importlib.util
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

SPEC = importlib.util.spec_from_file_location('acceptance', Path(__file__).with_name('verify_live_acceptance.py'))
acceptance = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(acceptance)

T0 = datetime(2026, 12, 20, 21, 0, tzinfo=timezone.utc)


def iso(t):
    return t.isoformat().replace('+00:00', 'Z')


def snapshot():
    """A snapshot that passes at T0 + 30 s: candle closed 2 min before, forecast due in 3 min."""
    rows = {}
    for symbol in acceptance.SYMBOLS:
        candle = dict(symbol=symbol, data_origin='live_stream', open_time=iso(T0 - timedelta(minutes=2)))
        decision = T0 - timedelta(minutes=1)
        forecast = dict(candle, decision_time=iso(decision), issued_at_utc=iso(decision + timedelta(seconds=20)),
                        recorded_at_utc=iso(decision + timedelta(seconds=40)), outcome_due_at=iso(decision + timedelta(minutes=5)),
                        target_end_time=iso(decision + timedelta(minutes=4)), model_uid='rf', probability_high_volatility=0.1,
                        predict_high_volatility=False)
        outcome = dict(candle, recorded_at_utc=iso(T0 - timedelta(minutes=8)), outcome_due_at=iso(T0 - timedelta(minutes=3)),
                       outcome_observed_at=iso(T0 - timedelta(minutes=2)), model_uid='rf', future_rv_5m=0.001, label=0)
        for table, row in (('candles', candle), ('scores', candle), ('forecasts', forecast), ('outcomes', outcome)):
            rows.setdefault(table, dict(rows=[]))['rows'].append(row)
    return dict(rows, generated_at=iso(T0), metrics=dict(model_uid='rf', prediction_threshold_selected_on_validation=0.5),
                convergence=dict(replay_enabled=False))


def health(t):
    return dict(timestamp=iso(t), state='running', queries={k: dict(active=True) for k in 'abc'})


class LiveFreshnessTests(unittest.TestCase):
    def test_passes_right_after_publication(self):
        now = T0 + timedelta(seconds=30)
        self.assertEqual(acceptance.verify(snapshot(), health(now), now.timestamp()), [])

    def test_interrupted_publication_is_detected_without_a_new_snapshot(self):
        # Same snapshot, re-checked six minutes later, as the periodic check does.
        now = T0 + timedelta(minutes=6)
        failures = acceptance.verify(snapshot(), health(now), now.timestamp())
        self.assertIn('Snapshot is absent or stale', failures)
        self.assertIn('BTCUSDT: no fresh trade-derived candle', failures)
        self.assertIn('ETHUSDT: invalid or expired prediction', failures)

    def test_five_minute_threshold_is_unchanged(self):
        at_limit = T0 + timedelta(minutes=4)          # candle closed exactly 300 s ago
        just_after = at_limit + timedelta(seconds=1)
        self.assertNotIn('BTCUSDT: no fresh trade-derived candle',
                         acceptance.verify(snapshot(), health(at_limit), at_limit.timestamp()))
        self.assertIn('BTCUSDT: no fresh trade-derived candle',
                      acceptance.verify(snapshot(), health(just_after), just_after.timestamp()))

    def test_measures_report_forecast_validity_without_changing_the_verdict(self):
        now = T0 + timedelta(minutes=4, seconds=30)
        observed = acceptance.measures(snapshot(), health(now), now.timestamp())
        self.assertFalse(observed['BTCUSDT']['forecast_valid_now'])
        self.assertEqual(observed['ETHUSDT']['forecast_lead_at_recording_seconds'], 260.0)
        self.assertEqual(observed['BTCUSDT']['candle_age_seconds'], 330.0)


if __name__ == '__main__':
    unittest.main()
