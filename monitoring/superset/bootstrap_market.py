"""Configure the local PostgreSQL dataset and existing market dashboard template.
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
from monitoring.superset.market import create_dashboard

DATABASE = 'Binance Market Windows (read only)'
DASHBOARD = 'Binance · Marchés et risques (UTC) · Windows Asmaa'
SUFFIX = ' · Windows Asmaa'
HISTORY = 'Binance · Historique enregistré · PAS DU LIVE · Windows Asmaa'
HISTORY_SUFFIX = ' · historique enregistré'
STATUS_CHART = 'État de la collecte et des prévisions' + SUFFIX
# event_utc is the decision time and outcome_due_at is exactly five minutes later.
# PostgreSQL evaluates now() on every refresh, so an expired point cannot stay "valid".
VALID_NOW = "(measure <> 'probability_5m' OR event_utc + INTERVAL '5 minutes' > now())"
SERIES = ("CASE WHEN measure = 'probability_5m' THEN 'probability_5m · valide à l’actualisation' "
          "ELSE 'probability_5m_issued · historique enregistré' END")
LIVE_TIME_RANGE = "DATEADD(DATETIME('now'), -1, HOUR) : DATETIME('now')"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', type=int, default=8088)
    parser.add_argument('--env-file', type=Path, default=ROOT / 'monitoring/superset/.env')
    parser.add_argument('--snapshot',type=Path,default=ROOT/'monitoring/snapshot.json')
    parser.add_argument('--status-only', action='store_true', help='Refresh the explanatory status banner without changing charts')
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

        def update_status(dashboard, status_chart=None):
            # Static text: every changing fact is in the status panel, refreshed with the charts.
            text=("### Comment lire cet écran · heures UTC\n"
                  "**Le panneau « État de la collecte » fait foi** : il recalcule l'âge des données à chaque affichage. "
                  "ACTUELLE : dernière bougie clôturée depuis moins de 5 min ; EN RETARD : la collecte tourne mais le traitement ou la publication est en retard ; "
                  "SANS SIGNAL, ARRÊTÉE, INTERROMPUE ou EN ÉCHEC : aucune donnée nouvelle.\n\n"
                  "**Graphiques : dernière heure glissante**, actualisés toutes les 30 s. Un graphique vide signifie qu'aucun point n'existe sur cette heure ; le panneau d'état en donne la raison. "
                  "Les anciennes données sont dans le tableau de bord « Historique enregistré », distinct du live.\n\n"
                  "**Risque à +5 min :** probabilité du Random Forest, **non calibrée**, d'un mouvement absolu ≥ 1 %. « probability_5m » = prévisions dont l'échéance n'était pas passée **à la dernière actualisation** (heure « Vérifié_à_UTC » du panneau d'état) ; "
                  "« probability_5m_issued » = **historique** des prévisions enregistrées avant leur échéance, valides ou expirées. "
                  "Si aucune n'est valide, la série « probability_5m » disparaît et le panneau d'état indique « Aucune prévision actuellement valide » : une absence n'est pas une probabilité de 0. "
                  "Les points sont placés à l'heure de décision ; l'échéance est cinq minutes plus tard.\n\n"
                  "**Anomalie (0/1) :** signal des détecteurs sur une bougie déjà observée ; ce n'est ni une probabilité ni une prévision. Aucun ordre de trading.\n\n"
                  "[État technique détaillé dans Grafana](http://127.0.0.1:"+str(int(values.get('BMI_GRAFANA_PORT','3000')))+"/d/binance-health/)")
            detail=request('GET',f'dashboard/{dashboard}')['result']
            layout=json.loads(detail.get('position_json') or '{}')
            if 'GRID_ID' not in layout:raise RuntimeError('Existing dashboard layout missing; preserved')
            key='MARKDOWN-LIVE-STATUS'
            layout[key]=dict(id=key,type='MARKDOWN',children=[],parents=['ROOT_ID','GRID_ID'],
                meta=dict(code=text,width=12,height=38))
            children=layout['GRID_ID']['children']
            if key not in children:children.insert(0,key)
            if status_chart is not None:
                row,tile='ROW-LIVE-STATE','CHART-LIVE-STATE'
                layout[row]=dict(id=row,type='ROW',children=[tile],parents=['ROOT_ID','GRID_ID'],meta=dict(background='BACKGROUND_TRANSPARENT'))
                layout[tile]=dict(id=tile,type='CHART',children=[],parents=['ROOT_ID','GRID_ID',row],
                    meta=dict(chartId=status_chart,sliceName=STATUS_CHART,width=12,height=24))
                if row not in children:children.insert(0,row)
            metadata=json.loads(detail.get('json_metadata') or '{}')
            metadata['refresh_frequency']=30
            request('PUT',f'dashboard/{dashboard}',position_json=json.dumps(layout),json_metadata=json.dumps(metadata))
            return dict(dashboard_id=dashboard)

        if args.status_only:
            dashboards=listing('dashboard/')
            dashboard=next((x['id'] for x in dashboards if x['dashboard_title']==DASHBOARD),None)
            if dashboard is None:raise RuntimeError('Reference dashboard absent; run Start first')
            result=update_status(dashboard)
            args.report.parent.mkdir(parents=True,exist_ok=True)
            args.report.write_text(json.dumps(result,indent=2)+'\n')
            print(json.dumps(result))
            return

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
        dashboards = listing('dashboard/')
        dashboard = next((x['id'] for x in dashboards if x['dashboard_title'] == DASHBOARD), None)
        existing = listing('chart/')
        owned = [x for x in existing if x['slice_name'].endswith(SUFFIX)]

        def market_request(method, path, **body):
            nonlocal dashboard
            if method == 'POST' and path == 'dashboard/':
                if dashboard is None:
                    body['dashboard_title'] = DASHBOARD
                    dashboard = request(method, path, **body)['id']
                return {'id': dashboard}
            if method == 'POST' and path == 'chart/':
                body['slice_name'] += SUFFIX
                match = next((x for x in owned if x['slice_name'] == body['slice_name']), None)
                if match:
                    return {'id': match['id']}
                params = json.loads(body['params'])
                params['time_range'] = LIVE_TIME_RANGE
                body['params'] = json.dumps(params)
                return request(method, path, **body)
            return request(method, path, **body)

        if dashboard is None or len(owned) < 8:
            dashboard = create_dashboard(market_request, dataset)
        owned_now = {x['slice_name']: x['id'] for x in listing('chart/') if x['slice_name'].endswith(SUFFIX)}
        status_dataset = next((x['id'] for x in datasets if x['table_name'] == 'live_status'
                               and x.get('schema') == 'market' and x['database']['id'] == database), None)
        if status_dataset is None:
            status_dataset = request('POST', 'dataset/', database=database, schema='market', table_name='live_status')['id']
        else:
            request('PUT', f'dataset/{status_dataset}/refresh')
        status_columns = ['Vérifié_à_UTC', 'Marché', 'Collecte', 'Bougie_clôturée_UTC', 'Âge_bougie_min',
                          'Publication_UTC', 'Prévision_5_min', 'Contexte_REST', 'WebSocket']
        status_body = dict(slice_name=STATUS_CHART, viz_type='table', datasource_id=status_dataset, datasource_type='table', cache_timeout=-1,
            dashboards=[dashboard], params=json.dumps(dict(datasource=f'{status_dataset}__table', viz_type='table', query_mode='raw',
                all_columns=status_columns, order_by_cols=[], adhoc_filters=[], row_limit=10, table_timestamp_format='smart_date')))
        status_chart = owned_now.get(STATUS_CHART)
        if status_chart is None:
            status_chart = request('POST', 'chart/', **status_body)['id']
        else:
            request('PUT', f'chart/{status_chart}', params=status_body['params'], cache_timeout=-1)
        charts = [i for name, i in owned_now.items() if name != STATUS_CHART]
        for name, chart_id in owned_now.items():
            if 'Risque à +5 min' not in name:
                continue
            params = json.loads(request('GET', f'chart/{chart_id}')['result']['params'])
            measures = next(x for x in params['adhoc_filters'] if x.get('subject') == 'measure')
            if not any(x.get('sqlExpression') == VALID_NOW for x in params['adhoc_filters']):
                measures.update(operator='IN', comparator=['probability_5m', 'probability_5m_issued'])
                params['adhoc_filters'].append(dict(clause='WHERE', expressionType='SQL', sqlExpression=VALID_NOW))
                params.update(groupby=[dict(expressionType='SQL', label='Série', sqlExpression=SERIES)],
                              markerEnabled=True, markerSize=6)
                request('PUT', f'chart/{chart_id}', params=json.dumps(params), cache_timeout=-1)
        # Repair only the invalid range created by this bootstrap. Preserve other edits.
        for chart_id in charts:
            chart_detail = request('GET', f'chart/{chart_id}')['result']
            params = json.loads(chart_detail['params'])
            if params.get('time_range') == 'Last hour':
                params['time_range'] = LIVE_TIME_RANGE
                request('PUT', f'chart/{chart_id}', params=json.dumps(params))
        update_status(dashboard, status_chart)
        if not any(x['dashboard_title'] == HISTORY for x in dashboards):
            def history_request(method, path, **body):
                if method == 'POST' and path == 'dashboard/':
                    body['dashboard_title'] = HISTORY
                if method == 'POST' and path == 'chart/':
                    body['slice_name'] += HISTORY_SUFFIX
                return request(method, path, **body)
            create_dashboard(history_request, dataset)
        # History shows the durable ledger, never the "valid now" measure.
        for item in listing('chart/'):
            if 'Risque à +5 min' in item['slice_name'] and item['slice_name'].endswith(HISTORY_SUFFIX):
                params = json.loads(request('GET', f"chart/{item['id']}")['result']['params'])
                measure = next(x for x in params['adhoc_filters'] if x.get('subject') == 'measure')
                if measure['comparator'] == 'probability_5m':
                    measure['comparator'] = 'probability_5m_issued'
                    params.update(markerEnabled=True, markerSize=6)
                    request('PUT', f"chart/{item['id']}", params=json.dumps(params))
        result = dict(database_id=database, dataset_id=dataset, dashboard_id=dashboard,
                      chart_ids=charts, chart_count=len(charts), temporal_column='event_utc',
                      configured_live_time_range=LIVE_TIME_RANGE,
                      value_column_type=columns['value'].get('type'),
                      database_role='market_reader', dashboard_url=f'{base}/superset/dashboard/{dashboard}/',
                      note='Configuration verified through API; this is not proof of published rows or visual chart rendering')
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(result, indent=2, ensure_ascii=False)+'\n', encoding='utf-8')
        print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == '__main__':
    main()
