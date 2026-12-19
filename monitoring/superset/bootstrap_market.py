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
LIVE_TIME_RANGE = "DATEADD(DATETIME('now'), -1, HOUR) : DATETIME('now')"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', type=int, default=8088)
    parser.add_argument('--env-file', type=Path, default=ROOT / 'monitoring/superset/.env')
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
        charts = [x['id'] for x in listing('chart/') if x['slice_name'].endswith(SUFFIX)]
        # Repair only the invalid range created by this bootstrap. Preserve other edits.
        for chart_id in charts:
            chart_detail = request('GET', f'chart/{chart_id}')['result']
            params = json.loads(chart_detail['params'])
            if params.get('time_range') == 'Last hour':
                params['time_range'] = LIVE_TIME_RANGE
                request('PUT', f'chart/{chart_id}', params=json.dumps(params))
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
