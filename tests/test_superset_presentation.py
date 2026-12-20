import json
import unittest

from monitoring.superset.bootstrap_market import (DASHBOARD, LIVE, VALID_NOW, help_text, label_colours,
                                                  layout, live_chart)
from monitoring.superset.market import SYMBOLS


class SupersetPresentationTests(unittest.TestCase):
    def charts(self):
        return {(s, m): live_chart(7, s, m) for s in SYMBOLS for m in LIVE}

    def test_titles_are_business_names(self):
        names = [name for name, _, _ in self.charts().values()] + [DASHBOARD]
        self.assertEqual(len(set(names)), len(names))
        for name in names:
            self.assertNotIn('Windows', name)
            self.assertNotIn('probability_5m', name)
            self.assertNotIn('live_stream', name)

    def test_risk_keeps_validity_filter_and_non_calibrated_wording(self):
        for symbol in SYMBOLS:
            name, _, params = live_chart(7, symbol, 'probability_5m')
            self.assertIn('estimation non calibrée', name)
            self.assertIn(VALID_NOW, [f.get('sqlExpression') for f in params['adhoc_filters']])
            self.assertEqual(params['y_axis_bounds'][0], 0)

    def test_series_colours_are_constant_per_market(self):
        colours = label_colours()
        for symbol, short in (('BTCUSDT', 'BTC'), ('ETHUSDT', 'ETH')):
            for measure in LIVE:
                series = live_chart(7, symbol, measure)[2]['groupby'][0]['sqlExpression']
                labels = [part.split("'")[0] for part in series.split("THEN '")[1:]]
                labels += [series.rsplit("ELSE '", 1)[1].split("'")[0]]
                for label in labels:
                    self.assertTrue(label.startswith(short), label)
                    self.assertIn(label, colours)
            self.assertEqual(colours[f'{short} · direct'], colours[f'{short} · encore valide'])

    def test_gaps_are_kept_and_prices_not_forced_to_zero(self):
        for symbol in SYMBOLS:
            price = live_chart(7, symbol, 'close_usdt')[2]
            self.assertTrue(price['truncateYAxis'])
            self.assertEqual(price['resample_method'], 'asfreq')
            self.assertNotIn('connectNulls', price)

    def test_layout_sections_in_order(self):
        charts = {key: (i, name) for i, (key, (name, _, _)) in enumerate(self.charts().items(), 1)}
        items = layout((99, 'Synthèse'), charts, help_text(3000))
        headers = [items[k]['meta']['text'] for k in items['GRID_ID']['children'] if items[k]['type'] == 'HEADER']
        self.assertEqual([h.split(' ·')[0] for h in headers], ['Synthèse', 'Marché', 'Détection', 'Prévision'])
        widths = {items[c]['meta']['width'] for k in items['GRID_ID']['children'] if items[k]['type'] == 'ROW'
                  for c in items[k]['children'] if items[c]['meta']['chartId'] != 99}
        self.assertEqual(widths, {6})
        json.dumps(items)


if __name__ == '__main__':
    unittest.main()
