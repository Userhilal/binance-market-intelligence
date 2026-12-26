$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
Push-Location $ProjectRoot

try {
    Write-Host "Creating/checking Phase 6 Kafka topics..." -ForegroundColor Cyan

    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server localhost:9092 `
        --create --if-not-exists `
        --topic binance.trades.realtime.v1 `
        --partitions 2 `
        --replication-factor 1
    if ($LASTEXITCODE -ne 0) { throw "Could not create/check the Binance trades topic." }

    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server localhost:9092 `
        --create --if-not-exists `
        --topic binance.anomalies.realtime.v1 `
        --partitions 2 `
        --replication-factor 1
    if ($LASTEXITCODE -ne 0) { throw "Could not create/check the Binance anomaly alerts topic." }

    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
    if ($LASTEXITCODE -ne 0) { throw "Could not list Kafka topics." }
}
finally {
    Pop-Location
}
