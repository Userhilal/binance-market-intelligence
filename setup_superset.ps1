param([switch]$SkipInit)
$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    $dir = 'monitoring/superset'
    $envFile = "$dir/.env"
    if (-not (Test-Path $envFile)) {
        function NewSecret { $bytes = New-Object byte[] 32; $rng = [Security.Cryptography.RandomNumberGenerator]::Create(); try { $rng.GetBytes($bytes); return ([BitConverter]::ToString($bytes)).Replace('-','').ToLowerInvariant() } finally { $rng.Dispose() } }
        @("MARKET_DB_PASSWORD=$(NewSecret)","MARKET_READER_PASSWORD=$(NewSecret)","SUPERSET_SECRET_KEY=$(NewSecret)","SUPERSET_ADMIN_PASSWORD=$(NewSecret)") | Set-Content -Encoding ASCII $envFile
    }
    docker compose --env-file $envFile -f "$dir/compose.yml" up -d --wait market-db
    if ($LASTEXITCODE -ne 0) { throw 'Postgres startup failed' }
    docker compose --env-file $envFile -f "$dir/compose.yml" build superset
    if ($LASTEXITCODE -ne 0) { throw 'Superset build failed' }
    if (-not $SkipInit) {
        docker compose --env-file $envFile -f "$dir/compose.yml" run --rm -T superset sh -c 'superset db upgrade && superset fab create-admin --username admin --firstname Binance --lastname Admin --email admin@localhost --password "$SUPERSET_ADMIN_PASSWORD" && superset init'
        if ($LASTEXITCODE -ne 0) { throw 'Superset initialization failed. If admin already exists, run superset db upgrade and superset init separately, then use -SkipInit.' }
    }
    docker compose --env-file $envFile -f "$dir/compose.yml" up -d superset
    if ($LASTEXITCODE -ne 0) { throw 'Superset startup failed' }
    Write-Host 'Superset: http://127.0.0.1:8088 | admin | password in monitoring/superset/.env (do not share)'
} finally { Pop-Location }
