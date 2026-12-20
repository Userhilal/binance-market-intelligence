"""Configure the local PostgreSQL datasets and the live market dashboard.

Every run reapplies the full presentation (titles, chart options, layout, colours,
column labels), so the dashboard can be rebuilt from this file alone.
Secrets stay in memory; objects owned by this bootstrap are reused on rerun.
"""
import argparse
import json
import sys
from pathlib import Path
from urllib.parse import quote_plus

import requests
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from monitoring.superset.market import PANELS, SYMBOLS, create_dashboard

DATABASE = 'Binance Market Windows (read only)'
DASHBOARD = 'Binance Market Intelligence — Surveillance du marché'
HISTORY = 'Binance Market Intelligence — Historique enregistré (pas du direct)'
# Names used by earlier versions, recognised so a rerun renames instead of duplicating.
OLD_DASHBOARD = 'Binance · Marchés et risques (UTC) · Windows Asmaa'
OLD_HISTORY = 'Binance · Historique enregistré · PAS DU LIVE · Windows Asmaa'
SUFFIX = ' · Windows Asmaa'
HISTORY_SUFFIX = ' · historique enregistré'
STATUS_CHART = 'Synthèse · collecte et prévisions'
OLD_STATUS_CHART = 'État de la collecte et des prévisions' + SUFFIX
# event_utc is the decision time and outcome_due_at is exactly five minutes later.
# PostgreSQL evaluates now() on every refresh, so an expired point cannot stay "valid".
VALID_NOW = "(measure <> 'probability_5m' OR event_utc + INTERVAL '5 minutes' > now())"
LIVE_TIME_RANGE = "DATEADD(DATETIME('now'), -1, HOUR) : DATETIME('now')"
NAMES = {'BTCUSDT': 'BTC', 'ETHUSDT': 'ETH'}
# One colour per market everywhere; the lighter tint marks a secondary series of that market.
COLOURS = {'BTC': ('#C2410C', '#F2B68C'), 'ETH': ('#4338CA', '#A9B1EE')}
STATUS_LABELS = {
    'État': 'État de la collecte', 'Marché': 'Marché', 'Dernière_bougie_UTC': 'Dernière bougie clôturée (UTC)',
    'Âge_min': 'Âge (min)', 'Publication_UTC': 'Dernière publication (UTC)',
    'Prévision_5_min': 'Prévision à 5 min', 'Sources': 'Sources', 'Vérifié_à_UTC': 'Vérifié à (UTC)'}
OBSERVATION_LABELS = {'event_utc': 'Heure (UTC)', 'symbol': 'Marché', 'data_origin': 'Provenance', 'value': 'Valeur'}


def series(name, measure):
    """Business legend: never a raw measure or provenance code."""
    if measure == 'probability_5m':
        return (f"CASE WHEN measure = 'probability_5m' THEN '{name} · encore valide' "
                f"ELSE '{name} · historique émis' END")
    return (f"CASE WHEN data_origin = 'live_stream' THEN '{name} · direct' "
            f"WHEN data_origin = 'exchange_backfill' THEN '{name} · complété par REST' "
            f"ELSE '{name} · autre provenance' END")


def label_colours():
    colours = {}
    for name, (main, tint) in COLOURS.items():
        colours.update({f'{name} · direct': main, f'{name} · encore valide': main,
                        f'{name} · complété par REST': tint, f'{name} · historique émis': tint,
                        f'{name} · autre provenance': '#8A8F98'})
    return colours


# measure -> title, chart type, metric label, number format, extra options
LIVE = {
    'close_usdt': ('Prix de clôture (USDT)', 'echarts_timeseries_line', 'Clôture', ',.2~f',
                   dict(truncateYAxis=True, y_axis_bounds=[None, None], markerEnabled=True, markerSize=2,
                        resample_rule='1T', resample_method='asfreq')),
    'base_volume': ('Volume échangé par minute ({unit})', 'echarts_timeseries_bar', 'Volume', ',.3~f',
                    dict(truncateYAxis=False, y_axis_bounds=[0, None])),
    'anomaly': ('Anomalies observées (1 = signalée, 0 = analysée sans signal)', 'echarts_timeseries_scatter',
                'Anomalie', '.1~f', dict(truncateYAxis=False, y_axis_bounds=[0, 1], markerSize=8)),
    'probability_5m': ('Risque de mouvement ≥ 1 % à 5 min · estimation non calibrée', 'echarts_timeseries_line',
                       'Probabilité estimée', '.3~p',
                       dict(truncateYAxis=False, y_axis_bounds=[0, None], markerEnabled=True, markerSize=5,
                            resample_rule='1T', resample_method='asfreq')),
}


def live_chart(dataset, symbol, measure):
    """Full, deterministic chart definition for the live dashboard."""
    name = NAMES[symbol]
    title, viz, metric, fmt, extra = LIVE[measure]
    filters = [dict(clause='WHERE', expressionType='SIMPLE', subject='event_utc', operator='TEMPORAL_RANGE',
                    comparator=LIVE_TIME_RANGE),
               dict(clause='WHERE', expressionType='SIMPLE', subject='symbol', operator='==', comparator=symbol)]
    if measure == 'probability_5m':
        filters += [dict(clause='WHERE', expressionType='SIMPLE', subject='measure', operator='IN',
                         comparator=['probability_5m', 'probability_5m_issued']),
                    dict(clause='WHERE', expressionType='SQL', sqlExpression=VALID_NOW)]
    else:
        filters.append(dict(clause='WHERE', expressionType='SIMPLE', subject='measure', operator='==', comparator=measure))
    params = dict(datasource=f'{dataset}__table', viz_type=viz, x_axis='event_utc', granularity_sqla='event_utc',
                  time_range=LIVE_TIME_RANGE, time_grain_sqla='PT1M', x_axis_sort_asc=True,
                  metrics=[dict(expressionType='SIMPLE', column=dict(column_name='value'), aggregate='MAX',
                                label=metric, hasCustomLabel=True)],
                  groupby=[dict(expressionType='SQL', label='Série', sqlExpression=series(name, measure))],
                  adhoc_filters=filters, row_limit=5000, color_scheme='supersetColors',
                  show_legend=measure == 'probability_5m', legendType='plain', legendOrientation='top', zoomable=False,
                  rich_tooltip=True, x_axis_time_format='%H:%M', tooltipTimeFormat='%d/%m %H:%M',
                  y_axis_format=fmt, y_axis_title='', x_axis_title='', logAxis=False, minorSplitLine=False,
                  stack=None, only_total=False, show_value=False, markerEnabled=False, markerSize=4,
                  annotation_layers=[], comparison_type='values', rolling_type=None)
    params.update(extra)
    return f"{name} · {title.format(unit=name)}", viz, params


def layout(status_chart, charts, help_text):
    """Header, summary, market, detection, forecast; uniform widths and heights."""
    root, grid = 'ROOT_ID', 'GRID_ID'
    items = {'DASHBOARD_VERSION_KEY': 'v2', root: dict(id=root, type='ROOT', children=[grid]),
             grid: dict(id=grid, type='GRID', parents=[root], children=[]),
             'HEADER_ID': dict(id='HEADER_ID', type='HEADER', meta=dict(text=DASHBOARD))}

    def add(key, kind, meta, children=()):
        items[key] = dict(id=key, type=kind, parents=[root, grid], children=list(children), meta=meta)
        items[grid]['children'].append(key)

    def row(key, tiles, height):
        cells = []
        for chart_id, name in tiles:
            cell = f'CHART-{chart_id}'
            items[cell] = dict(id=cell, type='CHART', parents=[root, grid, key], children=[],
                               meta=dict(chartId=chart_id, sliceName=name, width=12 // len(tiles), height=height))
            cells.append(cell)
        add(key, 'ROW', dict(background='BACKGROUND_TRANSPARENT'), cells)

    def header(key, text):
        add(key, 'HEADER', dict(text=text, headerSize='MEDIUM_HEADER', background='BACKGROUND_TRANSPARENT'))

    add('MARKDOWN-LIVE-STATUS', 'MARKDOWN', dict(code=help_text, width=12, height=12))
    header('HEADER-SYNTHESE', 'Synthèse')
    row('ROW-LIVE-STATE', [status_chart], 32)
    header('HEADER-MARCHE', 'Marché · prix et volumes')
    row('ROW-PRIX', [charts[(s, 'close_usdt')] for s in SYMBOLS], 44)
    row('ROW-VOLUME', [charts[(s, 'base_volume')] for s in SYMBOLS], 40)
    header('HEADER-DETECTION', 'Détection · anomalies observées')
    row('ROW-ANOMALIE', [charts[(s, 'anomaly')] for s in SYMBOLS], 30)
    header('HEADER-PREVISION', 'Prévision · risque de mouvement absolu ≥ 1 % à cinq minutes')
    row('ROW-RISQUE', [charts[(s, 'probability_5m')] for s in SYMBOLS], 44)
    return items


def help_text(grafana_port):
    return ("**Suivi en direct de BTC/USDT et ETH/USDT (Binance)** : prix, volumes, anomalies observées et risque estimé "
            "d'un mouvement d'au moins 1 % dans les cinq minutes. Heures **UTC** · dernière heure glissante · "
            "actualisation toutes les 30 s · aucun conseil ni ordre de trading.\n\n"
            "<details><summary>Aide à la lecture</summary>\n\n"
            "- **État** : 🟢 données récentes (bougie clôturée depuis moins de 5 min) · 🟠 retard · "
            "⚪ collecte arrêtée ou donnée indisponible · 🔴 erreur. L'âge est recalculé à chaque actualisation (« Vérifié à »).\n"
            "- **Prévision** : probabilité du Random Forest, **estimation non calibrée**. « Encore valide » : "
            "échéance pas encore passée à la dernière actualisation (heure « Vérifié à »). « Historique émis » : toutes les prévisions enregistrées "
            "avant leur échéance. Aucun point ne signifie aucune prévision, pas une probabilité de 0. Le point est placé à "
            "l'heure de décision, l'échéance est cinq minutes plus tard ; le préavis réel est dans la synthèse.\n"
            "- **Anomalie** : 1 = un détecteur a signalé la minute ; 0 = minute analysée sans signal ; aucun point = minute "
            "non analysée. Ce n'est ni une probabilité ni une prévision.\n"
            "- **Trous** : une minute sans donnée reste vide, rien n'est interpolé. « Complété par REST » : bougie officielle "
            "Binance utilisée en réparation, affichée en teinte claire de la couleur du marché.\n"
            "- Période passée : tableau de bord « Historique enregistré ». "
            f"[État technique détaillé (Grafana)](http://127.0.0.1:{grafana_port}/d/binance-health/)\n\n"
            "</details>")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', type=int, default=8088)
    parser.add_argument('--env-file', type=Path, default=ROOT / 'monitoring/superset/.env')
    parser.add_argument('--snapshot', type=Path, default=ROOT/'monitoring/snapshot.json')
    parser.add_argument('--status-only', action='store_true', help='Kept for compatibility: same as a full run')
    parser.add_argument('--report', type=Path, required=True)
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error('Invalid local port')
    values = dotenv_values(args.env_file)
    if not all(values.get(k) for k in ('SUPERSET_ADMIN_PASSWORD', 'MARKET_READER_PASSWORD')):
        raise SystemExit('Run setup_superset.ps1 first; local credentials are missing')
    secrets = [str(v) for v in values.values() if v]
    base = f'http://127.0.0.1:{args.port}'
    with requests.Session() as session:
        session.trust_env = False

        def request(method, path, **body):
            response = session.request(method, base+'/api/v1/'+path, json=body or None,
                                       timeout=60, allow_redirects=False)
            if not response.ok:
                detail = response.text
                for secret in secrets:
                    detail = detail.replace(secret, '[REDACTED]')
                raise RuntimeError(f'Superset {method} {path}: HTTP {response.status_code}: {detail}')
            return response.json()

        login = request('POST', 'security/login', username='admin',
                        password=values['SUPERSET_ADMIN_PASSWORD'], provider='db', refresh=False)
        token = login['access_token']
        secrets.append(token)
        session.headers['Authorization'] = 'Bearer '+token
        csrf = request('GET', 'security/csrf_token/')['result']
        secrets.append(csrf)
        session.headers['X-CSRFToken'] = csrf

        def listing(endpoint):
            rows = []
            for page in range(100):
                data = request('GET', f'{endpoint}?q=(page:{page},page_size:100)')
                chunk = data['result']
                rows.extend(chunk)
                if not chunk or len(rows) >= data['count']:
                    return rows
            raise RuntimeError('Unexpected metadata pagination size; nothing deleted')

        def label_columns(dataset_id, labels):
            """Readable headers through Superset's own column labels (verbose names)."""
            keep = ('id', 'column_name', 'type', 'verbose_name', 'description', 'expression', 'filterable',
                    'groupby', 'is_active', 'is_dttm', 'python_date_format', 'extra', 'advanced_data_type', 'uuid')
            columns = [{k: c[k] for k in keep if k in c} for c in request('GET', f'dataset/{dataset_id}')['result']['columns']]
            missing = set(labels) - {c['column_name'] for c in columns}
            if missing:
                raise RuntimeError(f'Dataset {dataset_id} lacks columns {sorted(missing)}')
            if any(c.get('verbose_name') != labels.get(c['column_name'], c.get('verbose_name')) for c in columns):
                for c in columns:
                    c['verbose_name'] = labels.get(c['column_name'], c.get('verbose_name'))
                request('PUT', f'dataset/{dataset_id}', columns=columns)

        databases = listing('database/')
        database = next((x['id'] for x in databases if x['database_name'] == DATABASE), None)
        if database is None:
            uri = 'postgresql+psycopg2://market_reader:'+quote_plus(values['MARKET_READER_PASSWORD'])+'@market-db:5432/binance'
            database = request('POST', 'database/', database_name=DATABASE, sqlalchemy_uri=uri,
                               expose_in_sqllab=False, allow_ctas=False, allow_cvas=False, allow_dml=False)['id']
        datasets = listing('dataset/')
        dataset = next((x['id'] for x in datasets if x['table_name'] == 'observations'
                        and x.get('schema') == 'market' and x['database']['id'] == database), None)
        if dataset is None:
            dataset = request('POST', 'dataset/', database=database, schema='market', table_name='observations')['id']
        detail = request('GET', f'dataset/{dataset}')['result']
        columns = {x['column_name']: x for x in detail['columns']}
        if not columns.get('event_utc', {}).get('is_dttm') or 'value' not in columns:
            raise RuntimeError('Dataset temporal/numeric columns do not match the market contract')
        if detail.get('main_dttm_col') != 'event_utc':
            request('PUT', f'dataset/{dataset}', main_dttm_col='event_utc')
        label_columns(dataset, OBSERVATION_LABELS)

        dashboards = listing('dashboard/')
        dashboard = next((x['id'] for x in dashboards if x['dashboard_title'] in (DASHBOARD, OLD_DASHBOARD)), None)
        names = {x['slice_name']: x['id'] for x in listing('chart/')}
        # Each live chart is found under its current or former name.
        keys = {}
        for symbol in SYMBOLS:
            for measure, old_title, *_ in PANELS:
                keys[f'{symbol} · {old_title}{SUFFIX}'] = (symbol, measure)
        found = {}
        for old, key in keys.items():
            chart_id = names.get(live_chart(dataset, *key)[0]) or names.get(old)
            if chart_id:
                found[key] = chart_id

        def market_request(method, path, **body):
            nonlocal dashboard
            if method == 'POST' and path == 'dashboard/':
                if dashboard is None:
                    body['dashboard_title'] = DASHBOARD
                    dashboard = request(method, path, **body)['id']
                return {'id': dashboard}
            if method == 'POST' and path == 'chart/':
                key = keys[body['slice_name'] + SUFFIX]
                if key not in found:
                    found[key] = request(method, path, **body)['id']
                return {'id': found[key]}
            return request(method, path, **body)

        if dashboard is None or len(found) < len(keys):
            create_dashboard(market_request, dataset)

        status_dataset = next((x['id'] for x in datasets if x['table_name'] == 'live_status'
                               and x.get('schema') == 'market' and x['database']['id'] == database), None)
        if status_dataset is None:
            status_dataset = request('POST', 'dataset/', database=database, schema='market', table_name='live_status')['id']
        else:
            request('PUT', f'dataset/{status_dataset}/refresh')
        label_columns(status_dataset, STATUS_LABELS)
        status_params = json.dumps(dict(
            datasource=f'{status_dataset}__table', viz_type='table', query_mode='raw', all_columns=list(STATUS_LABELS),
            order_by_cols=[], adhoc_filters=[], row_limit=10, server_pagination=False, include_search=False,
            show_cell_bars=False, align_pn=False, color_pn=False, allow_rearrange_columns=False,
            table_timestamp_format='smart_date', column_config={'Âge_min': dict(d3NumberFormat='.1f')}))
        status_chart = names.get(STATUS_CHART) or names.get(OLD_STATUS_CHART)
        if status_chart is None:
            status_chart = request('POST', 'chart/', slice_name=STATUS_CHART, viz_type='table', datasource_id=status_dataset,
                                   datasource_type='table', cache_timeout=-1, dashboards=[dashboard], params=status_params)['id']
        else:
            request('PUT', f'chart/{status_chart}', slice_name=STATUS_CHART, params=status_params, cache_timeout=-1)

        charts = {}
        for key, chart_id in found.items():
            name, viz, params = live_chart(dataset, *key)
            request('PUT', f'chart/{chart_id}', slice_name=name, viz_type=viz, params=json.dumps(params), cache_timeout=-1)
            charts[key] = (chart_id, name)

        detail = request('GET', f'dashboard/{dashboard}')['result']
        metadata = json.loads(detail.get('json_metadata') or '{}')
        metadata.update(refresh_frequency=30, color_scheme='supersetColors', label_colors=label_colours(),
                        cross_filters_enabled=False)
        request('PUT', f'dashboard/{dashboard}', dashboard_title=DASHBOARD, json_metadata=json.dumps(metadata),
                position_json=json.dumps(layout((status_chart, STATUS_CHART), charts,
                                                help_text(int(values.get('BMI_GRAFANA_PORT', '3000'))))))

        history = next((x['id'] for x in dashboards if x['dashboard_title'] in (HISTORY, OLD_HISTORY)), None)
        if history is None:
            def history_request(method, path, **body):
                if method == 'POST' and path == 'dashboard/':
                    body['dashboard_title'] = HISTORY
                if method == 'POST' and path == 'chart/':
                    body['slice_name'] += HISTORY_SUFFIX
                return request(method, path, **body)
            history = create_dashboard(history_request, dataset)
        else:
            request('PUT', f'dashboard/{history}', dashboard_title=HISTORY)
        # History shows the durable ledger, never the "valid now" measure.
        for item in listing('chart/'):
            if 'Risque à +5 min' in item['slice_name'] and item['slice_name'].endswith(HISTORY_SUFFIX):
                params = json.loads(request('GET', f"chart/{item['id']}")['result']['params'])
                measure = next(x for x in params['adhoc_filters'] if x.get('subject') == 'measure')
                if measure['comparator'] == 'probability_5m':
                    measure['comparator'] = 'probability_5m_issued'
                    params.update(markerEnabled=True, markerSize=6)
                    request('PUT', f"chart/{item['id']}", params=json.dumps(params))
        result = dict(database_id=database, dataset_id=dataset, dashboard_id=dashboard, history_dashboard_id=history,
                      status_chart_id=status_chart, chart_ids=sorted(i for i, _ in charts.values()),
                      chart_count=len(charts), temporal_column='event_utc',
                      configured_live_time_range=LIVE_TIME_RANGE,
                      value_column_type=columns['value'].get('type'),
                      database_role='market_reader', dashboard_url=f'{base}/superset/dashboard/{dashboard}/',
                      note='Configuration verified through API; this is not proof of published rows or visual chart rendering')
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(result, indent=2, ensure_ascii=False)+'\n', encoding='utf-8')
        print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == '__main__':
    main()
