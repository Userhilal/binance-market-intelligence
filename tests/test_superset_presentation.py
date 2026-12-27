import json
import unittest

from monitoring.superset.bootstrap_market import (DASHBOARD, LIVE, VALID_NOW, help_text, label_colours,
                                                  layout, live_chart)
from monitoring.superset import presentation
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

    def extra(self):
        views = {name: i for i, name in enumerate(('summary_cards', 'candle_chart', 'recent_alerts', 'candles'), 50)}
        return presentation.extra_charts(7, views)

    def test_layout_sections_in_order(self):
        charts = {key: (i, name) for i, (key, (name, _, _)) in enumerate(self.charts().items(), 1)}
        extra = {key: (i, value[0]) for i, (key, value) in enumerate(self.extra().items(), 100)}
        items = layout(DASHBOARD, (99, 'Synthèse'), charts, extra, help_text(3000))
        self.assertEqual(items['TABS-MAIN']['children'], ['TAB-OVERVIEW', 'TAB-DETAIL'])
        page = items['TAB-OVERVIEW']['children']
        headers = [items[k]['meta']['text'] for k in page if items[k]['type'] == 'HEADER']
        self.assertEqual([h.split(' ·')[0] for h in headers], ['Marché', 'Détection', 'Prévision'])
        placed = [v['meta']['chartId'] for v in items.values() if isinstance(v, dict) and v.get('type') == 'CHART']
        self.assertEqual(sorted(placed), sorted([99, *(i for i, _ in charts.values()), *(i for i, _ in extra.values())]))
        json.dumps(items)

    def test_detail_charts_only_use_live_results_and_show_their_threshold(self):
        for key in ('iforest', 'kmeans', 'risk', 'trades'):
            _, _, _, params = self.extra()[key]
            rules = {f['subject']: f['comparator'] for f in params['adhoc_filters']}
            self.assertEqual(rules['data_origin'], 'live_stream')
            self.assertEqual(any(m.endswith('threshold') for m in rules['measure']), key != 'trades')

    def test_market_filter_leaves_the_side_by_side_charts_alone(self):
        market, period = presentation.filters(7, {1, 2, 3}, {4, 5}, {1, 4})
        self.assertEqual(market['scope']['excluded'], [1, 2, 3])
        self.assertEqual(period['chartsInScope'], [2, 3, 5])


if __name__ == '__main__':
    unittest.main()
