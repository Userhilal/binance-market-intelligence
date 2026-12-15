param([switch]$CheckSuperset)
$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    & .\.venv\Scripts\python.exe tests/verify_live_acceptance.py
    if ($LASTEXITCODE -ne 0) { throw 'Live snapshot gate failed; no final acceptance' }
    & .\streaming\scripts\verify_phase6_pipeline.ps1
    if ($LASTEXITCODE -ne 0) { throw 'Spark/Delta/Kafka verification failed' }
    docker compose -f monitoring/grafana/compose.yml exec -T binance-exporter python -c "import json,urllib.request; r=json.load(urllib.request.urlopen('http://prometheus:9090/api/v1/query?query=up')); assert r['status']=='success' and any(x['value'][1]=='1' for x in r['data']['result']); print('PROMETHEUS_EXPORTER_UP')"
    if ($LASTEXITCODE -ne 0) { throw 'Prometheus exporter verification failed' }
    if ($CheckSuperset) {
        docker compose --env-file monitoring/superset/.env -f monitoring/superset/compose.yml exec -T market-db psql -U binance_admin -d binance -v ON_ERROR_STOP=1 -c "SELECT symbol,measure,count(*) FROM market.observations WHERE data_origin='live_stream' GROUP BY symbol,measure ORDER BY symbol,measure;"
        if ($LASTEXITCODE -ne 0) { throw 'Superset data source verification failed' }
        $r = Invoke-WebRequest -UseBasicParsing http://127.0.0.1:8088/health
        if ($r.StatusCode -ne 200) { throw 'Superset health failed' }
    }
    Write-Host 'Live checks completed; review holdout verification and the UI independently before final sign-off.'
} finally { Pop-Location }
