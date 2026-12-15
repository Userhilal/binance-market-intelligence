$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Push-Location $ProjectRoot

try {
    Write-Host "===== DOCKER SERVICES =====" -ForegroundColor Cyan
    docker compose ps
    if ($LASTEXITCODE -ne 0) { throw "docker compose ps failed" }

    Write-Host "`n===== REALTIME TOPIC =====" -ForegroundColor Cyan
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server localhost:9092 --describe `
        --topic binance.trades.realtime.v1
    if ($LASTEXITCODE -ne 0) { throw "Kafka topic check failed" }

    Write-Host "`n===== PHASE 5 MODEL AND CONFIG FILES =====" -ForegroundColor Cyan
    $requiredFiles = @(
        ".\config\anomaly_detection.json",
        ".\models\anomaly_detection\btcusdt_anomaly_models.joblib",
        ".\models\anomaly_detection\ethusdt_anomaly_models.joblib"
    )
    foreach ($file in $requiredFiles) {
        if (-not (Test-Path -LiteralPath $file)) { throw "Required Phase 4/5 file is missing: $file" }
        Write-Host "Found $file" -ForegroundColor Green
    }

    Write-Host "`n===== PYTHON DEPENDENCIES =====" -ForegroundColor Cyan
    $Python = Join-Path $ProjectRoot '.venv/Scripts/python.exe'
    if (-not (Test-Path -LiteralPath $Python)) { throw "Project virtual environment is missing: $Python" }
    & $Python -c "import websockets, confluent_kafka, dotenv, requests; print('websockets', websockets.__version__); print('confluent-kafka', confluent_kafka.__version__); print('python-dotenv OK'); print('requests', requests.__version__)"
    if ($LASTEXITCODE -ne 0) { throw "Project virtual-environment dependency check failed" }

    Write-Host "`nPHASE6_ENVIRONMENT_CHECK_PASSED" -ForegroundColor Green
}
finally {
    Pop-Location
}
