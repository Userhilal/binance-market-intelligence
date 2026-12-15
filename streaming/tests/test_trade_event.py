"""Unit tests for the Binance trade event normalizer (no network/Kafka calls)."""

import unittest
from datetime import datetime, timezone

from streaming.common.trade_event import normalize_trade_event


class NormalizeTradeEventTests(unittest.TestCase):
    def setUp(self):
        self.received_at = datetime(2026, 12, 13, 13, 0, 0, tzinfo=timezone.utc)
        self.envelope = {
            "stream": "btcusdt@trade",
            "data": {
                "e": "trade",
                "E": 1797166800000,
                "s": "BTCUSDT",
                "t": 123456,
                "p": "90000.12000000",
                "q": "0.01250000",
                "b": 100,
                "a": 101,
                "T": 1797166799999,
                "m": True,
                "M": True,
            },
        }

    def test_normalizes_trade_without_float_conversion(self):
        event = normalize_trade_event(self.envelope, self.received_at)
        self.assertEqual(event["symbol"], "BTCUSDT")
        self.assertEqual(event["price"], "90000.12000000")
        self.assertEqual(event["quantity"], "0.01250000")
        self.assertEqual(event["trade_id"], 123456)
        self.assertEqual(event["quote_quantity"], "1125.0015000000000000")
        self.assertIs(event["buyer_maker"], True)
        self.assertEqual(event["received_at_utc"], "2026-12-13T13:00:00.000Z")

    def test_ignores_non_trade_event(self):
        envelope = {"stream": "btcusdt@trade", "data": {"e": "someOtherEvent"}}
        self.assertIsNone(normalize_trade_event(envelope, self.received_at))

    def test_rejects_unsupported_symbol(self):
        self.envelope["data"]["s"] = "BNBUSDT"
        with self.assertRaises(ValueError):
            normalize_trade_event(self.envelope, self.received_at)

    def test_rejects_zero_price(self):
        self.envelope["data"]["p"] = "0"
        with self.assertRaises(ValueError):
            normalize_trade_event(self.envelope, self.received_at)

    def test_rejects_corrupt_identifiers_and_times(self):
        for field, value in (("t", True), ("t", 1.2), ("t", 2**63), ("T", 2**62), ("E", -1)):
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                envelope = {**self.envelope, "data": {**self.envelope["data"], field: value}}
                normalize_trade_event(envelope, self.received_at)

    def test_rejects_unrepresentable_decimal_values(self):
        for field, value in (("p", "1e200"), ("q", "1e-19"), ("q", "NaN"), ("p", "Infinity"),
                             ("q", "0.000000000000000001")):
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                envelope = {**self.envelope, "data": {**self.envelope["data"], field: value}}
                normalize_trade_event(envelope, self.received_at)

    def test_rejects_stream_symbol_mismatch(self):
        self.envelope["stream"] = "ethusdt@trade"
        with self.assertRaises(ValueError):
            normalize_trade_event(self.envelope, self.received_at)


if __name__ == "__main__":
    unittest.main()
