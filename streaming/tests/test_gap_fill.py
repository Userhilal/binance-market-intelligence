import unittest
from unittest import mock

from streaming.common.trade_event import GAP_FILL_SOURCE, LIVE_SOURCES, normalize_rest_trade
try:
    from streaming.producer import gap_fill
except ModuleNotFoundError as exc:  # the producer runs on Windows, not in the Spark container
    raise unittest.SkipTest(f"Producer libraries are not installed here: {exc}")


def row(trade_id, time=1798308723526):
    # Shape of a real historicalTrades row.
    return {"id": trade_id, "price": "49580.02000000", "qty": "0.00011000", "quoteQty": "5.45380220",
            "time": time, "isBuyerMaker": True, "isBestMatch": True}


class GapFillTests(unittest.TestCase):
    def pages(self, available):
        def fetch(symbol, start):
            return [row(i) for i in available if i >= start][:gap_fill.PAGE]
        return fetch

    def ids(self, *args, available):
        return [e["trade_id"] for e in gap_fill.missing_trades(
            "BTCUSDT", *args, fetch=self.pages(available), latest=lambda symbol: max(available))]

    def test_only_the_missing_ids_are_returned(self):
        self.assertEqual(self.ids(10, 14, available=range(1, 100)), [11, 12, 13])
        self.assertEqual(self.ids(10, 11, available=range(1, 100)), [])

    def test_pagination_until_latest(self):
        self.assertEqual(self.ids(0, available=range(1, 2501)), list(range(1, 2501)))

    def test_incomplete_or_shifted_range_is_not_published(self):
        with self.assertRaises(ValueError):
            self.ids(10, 20, available=range(1, 15))
        with self.assertRaises(ValueError):
            self.ids(10, 20, available=[11, 13, 14])

    def test_hopeless_gap_is_refused_before_any_download(self):
        def fetch(*_):
            self.fail("No page may be requested")
        with self.assertRaisesRegex(ValueError, "above the limit"):
            gap_fill.missing_trades("BTCUSDT", 1, fetch=fetch, latest=lambda symbol: gap_fill.MAX_GAP_TRADES + 2)

    def test_one_failing_market_does_not_discard_the_other(self):
        def missing(symbol, last_id):
            if symbol == "ETHUSDT":
                raise ValueError("too long")
            return [normalize_rest_trade(symbol, row(last_id + 1))]
        with mock.patch.object(gap_fill, "missing_trades", missing), self.assertLogs("binance_gap_fill", "ERROR"):
            events = gap_fill.recover({"ETHUSDT": 1, "BTCUSDT": 7})
        self.assertEqual([(e["symbol"], e["trade_id"]) for e in events], [("BTCUSDT", 8)])

    def test_recovered_trade_keeps_its_own_provenance(self):
        event = normalize_rest_trade("BTCUSDT", row(5))
        self.assertEqual(event["source"], GAP_FILL_SOURCE)
        self.assertIn(event["source"], LIVE_SOURCES)
        self.assertEqual((event["trade_id"], event["price"], event["quantity"], event["buyer_maker"]),
                         (5, "49580.02000000", "0.00011000", True))


if __name__ == "__main__":
    unittest.main()
