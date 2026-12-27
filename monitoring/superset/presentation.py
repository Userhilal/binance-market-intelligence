"""Summary cards, market detail, filters and style of the live Superset dashboard."""
from monitoring.superset.market import SYMBOLS

DEFAULT_PERIOD = "DATEADD(DATETIME('now'), -1, HOUR) : DATETIME('now')"
SCORE_COLOURS = {'Score': '#2A78D6', 'Seuil d’alerte': '#6B7280', 'Probabilité estimée': '#2A78D6',
                 'Seuil de décision': '#6B7280', 'Transactions': '#2A78D6'}

ALERT_COLUMNS = ('event_utc', 'Marché', 'Clôture', 'Détecteurs', 'Sévérité', 'Score_Isolation_Forest', 'Score_KMeans')
CANDLE_COLUMNS = ('event_utc', 'open', 'high', 'low', 'close', 'volume', 'trades')
CANDLE_LABELS = {'event_utc': 'Minute (UTC)', 'open': 'Ouverture', 'high': 'Haut', 'low': 'Bas', 'close': 'Clôture',
                 'volume': 'Volume', 'trades': 'Transactions'}
ALERT_LABELS = {'event_utc': 'Minute (UTC)', 'Score_Isolation_Forest': 'Score Isolation Forest', 'Score_KMeans': 'Distance K-Means'}

CSS = """.dashboard{background:#F4F6F9}
.dashboard-component-chart-holder{border-radius:8px;box-shadow:0 1px 3px rgba(15,23,42,.08)}
.dashboard .chart-header .header-title{font-weight:600}
.dashboard-component-chart-holder:has(.bmi-cards) thead th,.dashboard-component-chart-holder:has(.bmi-candles) thead th{height:1px;padding:0!important;border:0!important;font-size:0;line-height:0}
.dashboard-component-chart-holder:has(.bmi-cards) thead th *,.dashboard-component-chart-holder:has(.bmi-candles) thead th *{display:none}
.dashboard-component-chart-holder:has(.bmi-cards) td,.dashboard-component-chart-holder:has(.bmi-candles) td{border:0!important;padding:0!important;background:#fff!important;white-space:normal}
.bmi-cards{display:grid;grid-template-columns:1fr 1fr;gap:16px;padding:2px}
.bmi-card{border:1px solid #E5E7EB;border-left:5px solid #C2410C;border-radius:8px;padding:14px 18px;background:#fff;color:#1F2937}
.bmi-card.bmi-ETH{border-left-color:#4338CA}
.bmi-head{display:flex;justify-content:space-between;align-items:baseline}
.bmi-name{font-size:16px;font-weight:600}.bmi-pair,.bmi-note,.bmi-label{color:#4B5563;font-size:12px}
.bmi-price{font-size:32px;font-weight:600;line-height:1.25}.bmi-unit{font-size:14px;font-weight:400;color:#4B5563}
.bmi-line{font-size:13px;color:#4B5563;margin-bottom:12px}.bmi-up{color:#0B6B55;font-weight:600}.bmi-down{color:#B3263F;font-weight:600}
.bmi-grid{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;border-top:1px solid #E5E7EB;padding-top:10px}
.bmi-value{font-size:16px;font-weight:600}.bmi-value.bmi-alert{color:#B3263F}.bmi-value.bmi-none{color:#6B7280}
.bmi-candles .bmi-note{margin-bottom:6px}.bmi-plot{position:relative;aspect-ratio:1010/358}.bmi-svg{display:block;width:100%}
.bmi-hits{position:absolute;top:0;bottom:8%;left:1.386%;width:90.3%;display:flex}
.bmi-hit{flex:1}.bmi-hit:hover{background:rgba(31,41,55,.08)}"""


def table(dataset, columns, **extra):
    params = dict(datasource=f'{dataset}__table', viz_type='table', query_mode='raw', all_columns=list(columns),
                  order_by_cols=[], adhoc_filters=[], row_limit=10, server_pagination=False, include_search=False,
                  show_cell_bars=False, allow_rearrange_columns=False, table_timestamp_format='%d/%m %H:%M')
    params.update(extra)
    return 'table', params


def timeseries(dataset, viz, labels, fmt, **extra):
    """One chart for the selected market; labels maps a stored measure to its legend."""
    cases = ' '.join(f"WHEN '{measure}' THEN '{label}'" for measure, label in labels.items())
    params = dict(datasource=f'{dataset}__table', viz_type=viz, x_axis='event_utc', granularity_sqla='event_utc',
                  time_range=DEFAULT_PERIOD, time_grain_sqla='PT1M', x_axis_sort_asc=True,
                  metrics=[dict(expressionType='SIMPLE', column=dict(column_name='value'), aggregate='MAX',
                                label='Valeur', hasCustomLabel=True)],
                  groupby=[dict(expressionType='SQL', label='Série', sqlExpression=f'CASE measure {cases} END')],
                  adhoc_filters=[
                      dict(clause='WHERE', expressionType='SIMPLE', subject='event_utc', operator='TEMPORAL_RANGE',
                           comparator=DEFAULT_PERIOD),
                      dict(clause='WHERE', expressionType='SIMPLE', subject='data_origin', operator='==', comparator='live_stream'),
                      dict(clause='WHERE', expressionType='SIMPLE', subject='measure', operator='IN', comparator=list(labels))],
                  row_limit=5000, color_scheme='supersetColors', show_legend=len(labels) > 1, legendType='plain',
                  legendOrientation='top', zoomable=False, rich_tooltip=True, x_axis_time_format='%H:%M',
                  tooltipTimeFormat='%d/%m %H:%M', y_axis_format=fmt, truncateYAxis=False, y_axis_bounds=[None, None],
                  markerEnabled=viz.endswith('line'), markerSize=3, stack=None)
    params.update(extra)
    if viz.endswith('line'):
        params.update(resample_rule='1T', resample_method='asfreq')
    return viz, params


def extra_charts(observations, views):
    """key -> (title, dataset, chart type, options) for everything outside the paired market charts."""
    alerts = table(views['recent_alerts'], ALERT_COLUMNS, order_by_cols=['["event_utc", false]'], row_limit=50,
                   column_config={'Clôture': dict(d3NumberFormat=',.2f'), 'Score_Isolation_Forest': dict(d3NumberFormat='.3f'),
                                  'Score_KMeans': dict(d3NumberFormat='.2f')})
    minutes = table(views['candles'], CANDLE_COLUMNS, order_by_cols=['["event_utc", false]'], row_limit=60,
                    column_config={**{name: dict(d3NumberFormat=',.2f') for name in ('open', 'high', 'low', 'close')},
                                   'volume': dict(d3NumberFormat=',.3f'), 'trades': dict(d3NumberFormat=',d')})
    line, bar = 'echarts_timeseries_line', 'echarts_timeseries_bar'
    return {
        'cards': ('Vue instantanée', views['summary_cards'], *table(views['summary_cards'], ('Synthèse',))),
        'candles': ('Chandeliers OHLCV d’une minute · 60 dernières minutes', views['candle_chart'],
                    *table(views['candle_chart'], ('Chandeliers',), row_limit=1)),
        'trades': ('Transactions par minute', observations,
                   *timeseries(observations, bar, {'trade_count': 'Transactions'}, ',d', y_axis_bounds=[0, None])),
        'iforest': ('Isolation Forest · score d’anomalie', observations,
                    *timeseries(observations, line, {'iforest_score': 'Score', 'iforest_threshold': 'Seuil d’alerte'}, '.2f',
                                truncateYAxis=True)),
        'kmeans': ('MiniBatch K-Means · distance au centre le plus proche', observations,
                   *timeseries(observations, line, {'kmeans_score': 'Score', 'kmeans_threshold': 'Seuil d’alerte'}, '.1f')),
        'risk': ('Random Forest · risque de mouvement ≥ 1 % à 5 min', observations,
                 *timeseries(observations, line, {'probability_5m_issued': 'Probabilité estimée',
                                                  'risk_threshold': 'Seuil de décision'}, '.0%', y_axis_bounds=[0, 1])),
        'alerts': ('Alertes récentes', views['recent_alerts'], *alerts),
        'minutes': ('Bougies minute par minute', views['candles'], *minutes),
    }


def filters(observations, overview, detail, fixed):
    """Period for every time series; market for the detail tab only."""
    scope = lambda excluded: dict(rootPath=['ROOT_ID'], excluded=sorted(excluded))
    common = dict(type='NATIVE_FILTER', cascadeParentIds=[])
    return [
        dict(common, id='NATIVE_FILTER-MARCHE', name='Marché détaillé', filterType='filter_select',
             description='S’applique à l’onglet « Analyse détaillée ». Cliquer BTCUSDT ou ETHUSDT dans la liste, sans taper, puis Appliquer.',
             targets=[dict(datasetId=observations, column=dict(name='symbol'))],
             defaultDataMask=dict(extraFormData=dict(filters=[dict(col='symbol', op='IN', val=[SYMBOLS[0]])]),
                                  filterState=dict(value=[SYMBOLS[0]], label=SYMBOLS[0]), ownState={}),
             controlValues=dict(enableEmptyFilter=True, defaultToFirstItem=False, multiSelect=False,
                                searchAllOptions=False, inverseSelection=False),
             scope=scope(overview), chartsInScope=sorted(detail), tabsInScope=['TAB-DETAIL']),
        dict(common, id='NATIVE_FILTER-PERIODE', name='Période affichée', filterType='filter_time',
             description='Les huit dernières heures environ sont publiées',
             targets=[{}], controlValues=dict(enableEmptyFilter=False),
             defaultDataMask=dict(extraFormData=dict(time_range=DEFAULT_PERIOD), filterState=dict(value=DEFAULT_PERIOD), ownState={}),
             scope=scope(fixed), chartsInScope=sorted((set(overview) | set(detail)) - set(fixed)),
             tabsInScope=['TAB-OVERVIEW', 'TAB-DETAIL']),
    ]


def layout(title, status_chart, charts, extra, help_text):
    """Two tabs: both markets side by side, then one market in detail."""
    root, tabs = 'ROOT_ID', 'TABS-MAIN'
    items = {'DASHBOARD_VERSION_KEY': 'v2', root: dict(id=root, type='ROOT', children=[tabs]),
             'GRID_ID': dict(id='GRID_ID', type='GRID', parents=[root], children=[]),
             'HEADER_ID': dict(id='HEADER_ID', type='HEADER', meta=dict(text=title)),
             tabs: dict(id=tabs, type='TABS', parents=[root], children=[], meta={})}

    def tab(key, text):
        items[key] = dict(id=key, type='TAB', parents=[root, tabs], children=[], meta=dict(text=text, defaultText='', placeholder=''))
        items[tabs]['children'].append(key)

    def add(page, key, kind, meta, children=()):
        items[key] = dict(id=key, type=kind, parents=[root, tabs, page], children=list(children), meta=meta)
        items[page]['children'].append(key)

    def row(page, key, tiles, height):
        cells = []
        for chart_id, name in tiles:
            cell = f'CHART-{chart_id}'
            items[cell] = dict(id=cell, type='CHART', parents=[root, tabs, page, key], children=[],
                               meta=dict(chartId=chart_id, sliceName=name, width=12 // len(tiles), height=height))
            cells.append(cell)
        add(page, key, 'ROW', dict(background='BACKGROUND_TRANSPARENT'), cells)

    def header(page, key, text):
        add(page, key, 'HEADER', dict(text=text, headerSize='MEDIUM_HEADER', background='BACKGROUND_TRANSPARENT'))

    overview, detail = 'TAB-OVERVIEW', 'TAB-DETAIL'
    tab(overview, 'Vue d’ensemble')
    row(overview, 'ROW-CARTES', [extra['cards']], 37)
    row(overview, 'ROW-LIVE-STATE', [status_chart], 31)
    header(overview, 'HEADER-MARCHE', 'Marché · prix et volumes')
    row(overview, 'ROW-PRIX', [charts[(s, 'close_usdt')] for s in SYMBOLS], 44)
    row(overview, 'ROW-VOLUME', [charts[(s, 'base_volume')] for s in SYMBOLS], 40)
    header(overview, 'HEADER-DETECTION', 'Détection · anomalies observées')
    row(overview, 'ROW-ANOMALIE', [charts[(s, 'anomaly')] for s in SYMBOLS], 30)
    header(overview, 'HEADER-PREVISION', 'Prévision · risque de mouvement absolu ≥ 1 % à cinq minutes')
    row(overview, 'ROW-RISQUE', [charts[(s, 'probability_5m')] for s in SYMBOLS], 44)
    add(overview, 'MARKDOWN-LIVE-STATUS', 'MARKDOWN', dict(code=help_text, width=12, height=14))
    tab(detail, 'Analyse détaillée')
    row(detail, 'ROW-CHANDELIERS', [extra['candles']], 73)
    header(detail, 'HEADER-SCORES', 'Scores des détecteurs · comparés au seuil de chaque modèle')
    row(detail, 'ROW-SCORES', [extra['iforest'], extra['kmeans']], 42)
    header(detail, 'HEADER-RISQUE', 'Risque à cinq minutes et activité')
    row(detail, 'ROW-RISQUE-DETAIL', [extra['risk'], extra['trades']], 42)
    header(detail, 'HEADER-ALERTES', 'Alertes et bougies en chiffres')
    row(detail, 'ROW-ALERTES', [extra['alerts'], extra['minutes']], 46)
    return items
