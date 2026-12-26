# Start the whole Binance platform after a reboot. Safe to run again: what already runs is left alone.
param(
    [switch]$Superset,
    [ValidateRange(30,900)] [int]$TimeoutSeconds = 300
)
$ErrorActionPreference = "Stop"
Push-Location $PSScriptRoot
try {
    New-Item -ItemType Directory -Force logs | Out-Null

    function Wait-Until([scriptblock]$Test, [string]$What) {
        $end = (Get-Date).AddSeconds($TimeoutSeconds)
        while (-not (& $Test)) {
            if ((Get-Date) -gt $end) { throw "$What did not become ready within $TimeoutSeconds s." }
            Start-Sleep -Seconds 3
        }
        Write-Host "OK  $What"
    }
    function Test-Url([string]$Url) {
        try { (Invoke-WebRequest -UseBasicParsing -TimeoutSec 5 $Url).StatusCode -eq 200 } catch { $false }
    }
    function Test-InSpark([string]$Script) {
        docker exec binance-spark-1 pgrep -f "^/usr/lib/jvm/.*$Script" | Out-Null
        $LASTEXITCODE -eq 0
    }
    # A minimized window per process, so that it outlives this script. Output goes to logs/.
    function Start-Logged([string]$Name, [string]$Command) {
        $log = Join-Path $PSScriptRoot "logs\$Name.log"
        if (Test-Path $log) { Move-Item -Force $log ($log -replace '\.log$', '.previous.log') }
        Start-Process cmd.exe -WindowStyle Minimized -WorkingDirectory $PSScriptRoot `
            -ArgumentList "/c title Binance $Name & $Command > `"$log`" 2>&1"
        Write-Host "OK  $Name started (logs\$Name.log)"
    }

    Wait-Until { cmd /c "docker info >nul 2>&1"; $LASTEXITCODE -eq 0 } "Docker Desktop"

    # 'docker start' keeps the containers, their Python packages and memory limits.
    # 'docker compose up' could recreate Spark and lose them.
    $containers = "binance-kafka-1", "binance-spark-1", "grafana-binance-exporter-1", "grafana-prometheus-1", "grafana-grafana-1"
    $known = @(docker ps -a --format "{{.Names}}")
    $missing = @($containers | Where-Object { $known -notcontains $_ })
    if ($missing) { throw "Containers missing: $($missing -join ', '). Follow the new-installation section of docs/RELANCE_BINANCE.md." }
    docker start binance-kafka-1 | Out-Null
    Wait-Until { (docker inspect -f "{{.State.Health.Status}}" binance-kafka-1) -eq "healthy" } "Kafka"
    docker start ($containers | Select-Object -Skip 1) | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "A container did not start." }
    Wait-Until { docker exec binance-spark-1 test -d /home/jovyan/lakehouse/checkpoints | Out-Null; $LASTEXITCODE -eq 0 } "Spark container and lakehouse"

    # The producer goes first: it recovers the trades missed during a short stop.
    $producer = Get-CimInstance Win32_Process -Filter "Name='python.exe'" | Where-Object CommandLine -match "binance_trade_producer"
    if ($producer) { Write-Host "OK  producer already running" }
    else { Start-Logged "producer" ".venv\Scripts\python.exe -u streaming\producer\binance_trade_producer.py --log-every 1000" }

    if (Test-InSpark "03_run_phase6_pipeline") { Write-Host "OK  Spark pipeline already running" }
    else {
        Start-Logged "spark-pipeline" "powershell -NoProfile -ExecutionPolicy Bypass -File streaming\scripts\run_phase6_pipeline.ps1 -StartingOffsets earliest -TriggerSeconds 15"
        Wait-Until { Test-InSpark "03_run_phase6_pipeline" } "Spark pipeline"
    }

    if (Test-InSpark "live_refresh") { Write-Host "OK  Grafana refresh already running" }
    else { Start-Logged "watch" "powershell -NoProfile -ExecutionPolicy Bypass -File run_phase789.ps1 -Step Watch" }

    if ($Superset) {
        docker compose --env-file monitoring/superset/.env -f monitoring/superset/compose.yml start
        if ($LASTEXITCODE -ne 0) { throw "Superset did not start. Run setup_superset.ps1 once first." }
        $publisher = Get-CimInstance Win32_Process -Filter "Name='powershell.exe'" | Where-Object CommandLine -match "-File publish_superset\.ps1"
        if ($publisher) { Write-Host "OK  Superset publication already running" }
        else { Start-Logged "superset-publish" "powershell -NoProfile -ExecutionPolicy Bypass -File publish_superset.ps1" }
        Wait-Until { Test-Url "http://127.0.0.1:8088/health" } "Superset"
    }

    Wait-Until { Test-Url "http://127.0.0.1:3000/api/health" } "Grafana"
    Wait-Until { Test-Url "http://127.0.0.1:9090/-/ready" } "Prometheus"
    Write-Host "`nGrafana: http://127.0.0.1:3000/d/binance-market"
    Write-Host "Anomaly scores and forecasts need 62 consecutive minutes after a gap."
}
finally { Pop-Location }
