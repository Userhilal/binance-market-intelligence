"""Summary cards, market detail, filters and style of the live Superset dashboard."""
from monitoring.superset.market import SYMBOLS

DEFAULT_PERIOD = "DATEADD(DATETIME('now'), -1, HOUR) : DATETIME('now')"
SCORE_COLOURS = {'Score': '#2A78D6', 'Seuil d’alerte': '#6B7280', 'Probabilité estimée': '#2A78D6',
                 'Seuil de décision': '#6B7280', 'Transactions': '#2A78D6'}

CARDS = """<div class="bmi-cards">{{#each data}}<div class="bmi-card {{code}}"><div class="bmi-head"><span class="bmi-name">{{name}}</span><span class="bmi-pair">{{code}} / USDT</span></div><div class="bmi-price">{{price}} <span class="bmi-unit">USDT</span></div><div class="bmi-line"><span class="bmi-{{trend}}">{{change_1h}}</span> sur 1 h · clôture de {{closed_at}} UTC</div><div class="bmi-grid"><div><div class="bmi-label">Risque ≥ 1 % à 5 min</div><div class="bmi-value bmi-{{risk_state}}">{{risk}}</div><div class="bmi-note">{{risk_when}} · seuil {{risk_threshold}}</div></div><div><div class="bmi-label">Détection</div><div class="bmi-value bmi-{{anomaly_state}}">{{anomaly}}</div><div class="bmi-note">minute de {{analysed_at}} · {{alerts_1h}} alerte(s) en 1 h</div></div><div><div class="bmi-label">Dernière minute</div><div class="bmi-value">{{volume}} {{code}}</div><div class="bmi-note">{{trades}} transactions</div></div></div></div>{{/each}}</div>"""
CARDS_STYLE = """.bmi-cards{display:grid;grid-template-columns:1fr 1fr;gap:16px;font-variant-numeric:normal}
.bmi-card{border:1px solid #E5E7EB;border-left:5px solid #C2410C;border-radius:8px;padding:14px 18px;background:#fff;color:#1F2937}
.bmi-card.ETH{border-left-color:#4338CA}
.bmi-head{display:flex;justify-content:space-between;align-items:baseline}
.bmi-name{font-size:16px;font-weight:600}.bmi-pair,.bmi-note,.bmi-label{color:#4B5563;font-size:12px}
.bmi-price{font-size:32px;font-weight:600;line-height:1.25}.bmi-unit{font-size:14px;font-weight:400;color:#4B5563}
.bmi-line{font-size:13px;color:#4B5563;margin-bottom:12px}.bmi-up{color:#0B6B55;font-weight:600}.bmi-down{color:#B3263F;font-weight:600}
.bmi-grid{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;border-top:1px solid #E5E7EB;padding-top:10px}
.bmi-value{font-size:16px;font-weight:600}.bmi-alert{color:#B3263F}.bmi-value.bmi-none{color:#6B7280}"""
CANDLES = """{{#each data}}<div class="bmi-candles"><div class="bmi-note">{{market}} · {{candles}} minutes sur 60, dont {{rest_candles}} complétées par REST (teinte claire) · dernière clôture {{closed_at}} UTC · bougie creuse : hausse, pleine : baisse · triangle : anomalie signalée</div>{{{svg}}}</div>{{/each}}"""
CANDLES_STYLE = ".bmi-candles{color:#1F2937}.bmi-candles svg{display:block;width:100%;height:auto}.bmi-note{color:#4B5563;font-size:12px;margin-bottom:4px}"
CARD_COLUMNS = ('symbol', 'code', 'name', 'price', 'closed_at', 'change_1h', 'trend', 'volume', 'trades', 'anomaly',
                'anomaly_state', 'analysed_at', 'alerts_1h', 'risk', 'risk_state', 'risk_when', 'risk_threshold')
CANDLE_COLUMNS = ('symbol', 'market', 'closed_at', 'candles', 'rest_candles', 'svg')
ALERT_COLUMNS = ('event_utc', 'Marché', 'Clôture', 'Détecteurs', 'Sévérité', 'Score_Isolation_Forest', 'Score_KMeans')
ALERT_LABELS = {'event_utc': 'Minute (UTC)', 'Score_Isolation_Forest': 'Score Isolation Forest', 'Score_KMeans': 'Distance K-Means'}

CSS = """.dashboard{background:#F4F6F9}
.dashboard-header-container,.dashboard .header-with-actions{border-bottom:3px solid #C2410C}
.dashboard-component-chart-holder{border-radius:8px;box-shadow:0 1px 3px rgba(15,23,42,.08)}
.dashboard .dashboard-component-header .header-style-option{color:#1F2937}
.dashboard .chart-header .header-title{font-weight:600}"""


def handlebars(dataset, columns, template, style):
    return 'handlebars', dict(datasource=f'{dataset}__table', viz_type='handlebars', query_mode='raw',
                              all_columns=list(columns), order_by_cols=['["symbol", true]'], adhoc_filters=[],
                              row_limit=10, handlebarsTemplate=template, styleTemplate=style)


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
    alerts = dict(datasource=f"{views['recent_alerts']}__table", viz_type='table', query_mode='raw',
                  all_columns=list(ALERT_COLUMNS), order_by_cols=['["event_utc", false]'], adhoc_filters=[], row_limit=50,
                  server_pagination=False, include_search=False, show_cell_bars=False, table_timestamp_format='%d/%m %H:%M',
                  column_config={'Clôture': dict(d3NumberFormat=',.2f'), 'Score_Isolation_Forest': dict(d3NumberFormat='.3f'),
                                 'Score_KMeans': dict(d3NumberFormat='.2f')})
    line, bar = 'echarts_timeseries_line', 'echarts_timeseries_bar'
    return {
        'cards': ('Vue instantanée', views['summary_cards'], *handlebars(views['summary_cards'], CARD_COLUMNS, CARDS, CARDS_STYLE)),
        'candles': ('Chandeliers OHLCV d’une minute · 60 dernières minutes', views['candle_chart'],
                    *handlebars(views['candle_chart'], CANDLE_COLUMNS, CANDLES, CANDLES_STYLE)),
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
        'alerts': ('Alertes récentes', views['recent_alerts'], 'table', alerts),
    }


def filters(observations, overview, detail, fixed):
    """Period for every time series; market for the detail tab only."""
    scope = lambda excluded: dict(rootPath=['ROOT_ID'], excluded=sorted(excluded))
    common = dict(type='NATIVE_FILTER', cascadeParentIds=[])
    return [
        dict(common, id='NATIVE_FILTER-MARCHE', name='Marché détaillé', filterType='filter_select',
             description='S’applique à l’onglet « Analyse détaillée »',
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
    row(overview, 'ROW-CARTES', [extra['cards']], 33)
    row(overview, 'ROW-LIVE-STATE', [status_chart], 24)
    header(overview, 'HEADER-MARCHE', 'Marché · prix et volumes')
    row(overview, 'ROW-PRIX', [charts[(s, 'close_usdt')] for s in SYMBOLS], 44)
    row(overview, 'ROW-VOLUME', [charts[(s, 'base_volume')] for s in SYMBOLS], 40)
    header(overview, 'HEADER-DETECTION', 'Détection · anomalies observées')
    row(overview, 'ROW-ANOMALIE', [charts[(s, 'anomaly')] for s in SYMBOLS], 30)
    header(overview, 'HEADER-PREVISION', 'Prévision · risque de mouvement absolu ≥ 1 % à cinq minutes')
    row(overview, 'ROW-RISQUE', [charts[(s, 'probability_5m')] for s in SYMBOLS], 44)
    add(overview, 'MARKDOWN-LIVE-STATUS', 'MARKDOWN', dict(code=help_text, width=12, height=14))
    tab(detail, 'Analyse détaillée')
    row(detail, 'ROW-CHANDELIERS', [extra['candles']], 62)
    header(detail, 'HEADER-SCORES', 'Scores des détecteurs · comparés au seuil de chaque modèle')
    row(detail, 'ROW-SCORES', [extra['iforest'], extra['kmeans']], 42)
    header(detail, 'HEADER-RISQUE', 'Risque à cinq minutes et activité')
    row(detail, 'ROW-RISQUE-DETAIL', [extra['risk'], extra['trades']], 42)
    header(detail, 'HEADER-ALERTES', 'Alertes d’anomalie')
    row(detail, 'ROW-ALERTES', [extra['alerts']], 40)
    return items
